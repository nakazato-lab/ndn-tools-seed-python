"""Persistent gRPC server for Python main() or main(input_bytes, args) functions."""
import asyncio
import logging
import importlib.util
import inspect
import os
import signal
import sys
import time
from pathlib import Path

import grpc
import function_pb2
import function_pb2_grpc
from opentelemetry import trace
from tracing import setup_tracing, function_span

LOG = logging.getLogger(__name__)
CPU_STAT_PATH = Path('/sys/fs/cgroup/cpu.stat')
MEMORY_PEAK_PATH = Path('/sys/fs/cgroup/memory.peak')
UINT64_MAX = (1 << 64) - 1


def read_cpu_sample():
    for line in CPU_STAT_PATH.read_text().splitlines():
        key, _, value = line.partition(' ')
        if key == 'usage_usec':
            usage_usec = int(value)
            if not 0 <= usage_usec <= UINT64_MAX:
                raise ValueError('usage_usec is outside the uint64 range')
            return usage_usec, time.monotonic()
    raise ValueError('usage_usec is missing from cpu.stat')


def collect_resource_usage(function_name, cpu_before):
    metrics = function_pb2.ExecutionMetrics()
    if cpu_before is not None:
        try:
            usage_before, time_before = cpu_before
            usage_after, time_after = read_cpu_sample()
            delta_usec = usage_after - usage_before
            if delta_usec < 0:
                raise ValueError('usage_usec decreased during execution')
            metrics.cpu_usage_usec = delta_usec
            elapsed_seconds = time_after - time_before
            if elapsed_seconds > 0:
                average_cores = delta_usec / 1_000_000 / elapsed_seconds
                metrics.cpu_average_cores = average_cores
                LOG.info(
                    'Container CPU during %s: delta=%d us, elapsed=%.9f s, average=%.6f cores',
                    function_name, delta_usec, elapsed_seconds, average_cores,
                )
            else:
                LOG.warning('Could not calculate average CPU cores for %s: nonpositive elapsed time',
                            function_name)
        except (OSError, ValueError) as exc:
            LOG.warning('Could not measure container CPU after executing %s: %s', function_name, exc)

    try:
        peak_bytes = int(MEMORY_PEAK_PATH.read_text())
        if not 0 <= peak_bytes <= UINT64_MAX:
            raise ValueError('memory.peak is outside the uint64 range')
        metrics.memory_peak_bytes = peak_bytes
        LOG.info(
            'Container memory peak after %s: %d bytes (%.2f MiB)',
            function_name, peak_bytes, peak_bytes / (1024 ** 2),
        )
    except (OSError, ValueError) as exc:
        LOG.warning('Could not read memory.peak after executing %s: %s', function_name, exc)
    return metrics


class PythonFunctionServicer(function_pb2_grpc.FunctionRuntimeServicer):
    def __init__(self, code_path):
        self.code_path = Path(code_path).resolve()
        self.function = None
        self.accepts_arguments = True

    def load_source(self):
        source_dir = str(self.code_path.parent)
        if source_dir not in sys.path:
            sys.path.insert(0, source_dir)
        spec = importlib.util.spec_from_file_location('deployed_function', self.code_path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        function = getattr(module, 'main', None)
        if not callable(function):
            function = getattr(module, 'execute', None)
        if not callable(function):
            raise ValueError('Python function must define main() or execute()')
        # Check whether the function declares any parameters.
        self.accepts_arguments = bool(inspect.signature(function).parameters)
        self.function = function
        LOG.info('Loaded Python function from %s', self.code_path)

    def execute(self, input_bytes, args):
        with trace.get_tracer(__name__).start_as_current_span('function.python'):
            if self.function is None:
                self.load_source()
            if self.accepts_arguments:
                return self.function(input_bytes, args)
            return self.function()

    async def Execute(self, request, context):
        with function_span(request, context):
            # Check whether a regular file exists at this path.
            if self.function is None and not self.code_path.is_file():
                await context.abort(grpc.StatusCode.FAILED_PRECONDITION, 'Function source has not been deployed')
            try:
                input_bytes = request.binary_input if request.HasField('binary_input') else None
                args = list(request.args)
                try:
                    cpu_before = read_cpu_sample()
                except (OSError, ValueError) as exc:
                    cpu_before = None
                    LOG.warning('Could not read cpu.stat before executing %s: %s', request.name, exc)

                result = self.execute(input_bytes, args)
                if result is not None and not isinstance(result, (bytes, str)):
                    raise TypeError('Python function must return bytes, str, or None')
                metrics = collect_resource_usage(request.name, cpu_before)
                if isinstance(result, bytes):
                    response = function_pb2.ExecutionResult(binary_result=result)
                else:
                    response = function_pb2.ExecutionResult(result=result or '')
                if metrics.ListFields():
                    response.metrics.CopyFrom(metrics)
                return response
            except Exception as exc:
                LOG.exception('Function execution failed')
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))


async def serve(port, code_path):
    provider = setup_tracing('function')
    server = grpc.aio.server(options=[('grpc.max_receive_message_length', -1)])
    try:
        runtime = PythonFunctionServicer(code_path)
        function_pb2_grpc.add_FunctionRuntimeServicer_to_server(runtime, server)
        if not server.add_insecure_port(f'0.0.0.0:{port}'):
            raise RuntimeError(f'Cannot bind gRPC port {port}')
        await server.start()
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        LOG.info('Python runtime listening on %s', port)
        try:
            await stop.wait()
        finally:
            await server.stop(grace=2)
    finally:
        if provider is not None:
            provider.shutdown()


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO)
    asyncio.run(serve(
        sys.argv[1] if len(sys.argv) > 1 else '50051',
        sys.argv[2] if len(sys.argv) > 2 else os.getenv('FUNCTION_CODE_PATH', '/app/func.py')))
