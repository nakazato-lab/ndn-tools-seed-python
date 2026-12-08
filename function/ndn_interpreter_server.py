"""gRPC bridge to the in-process ndn-interpreter runtime."""
import asyncio
import logging
import os
import signal
import sys
import grpc
import function_pb2
import function_pb2_grpc

import time
from ndn_runtime import DeployedFunction
from package_receiver import PackageReceiver
from tracing import setup_tracing, function_span
from pathlib import Path

LOG = logging.getLogger(__name__)


class FunctionRuntimeServicer(PackageReceiver, function_pb2_grpc.FunctionRuntimeServicer):
    def __init__(self, code_path, package_required=False):
        PackageReceiver.__init__(self, code_path, package_required)
        self.function = None
        if not package_required:
            self.load_source()

    def load_source(self):
        source = self.code_path.read_text(encoding='utf-8')
        self.function = DeployedFunction.load(source, code_path=self.code_path)
        LOG.info('Loaded .ndn source from %s (%d bytes)', self.code_path, len(source.encode('utf-8')))

    async def ExecuteFunction(self, request, context):
        with function_span(request, context):
            if not self.package_ready:
                await context.abort(grpc.StatusCode.FAILED_PRECONDITION, 'Function package has not been uploaded')
            if request.HasField('binary_input'):
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, 'Binary arguments require the Python runtime')
            try:
                try:
                    cpu_usage_path = Path("/sys/fs/cgroup/cpu.stat")
                    cpu_usage_before= read_cpu_usage_usec(cpu_usage_path)
                    cpu_count_star_time = time.monotonic()
                except (OSError, ValueError) as exc:
                    cpu_usage_before = None
                    LOG.warning('Could not read cpu_usage_before: %s',exc)

                remaining = context.time_remaining()
                async with asyncio.timeout(min(remaining, 20) if remaining is not None else 20):
                    result = await self.function.execute(list(request.args))
                
                try:
                    if cpu_usage_before is not None:
                        cpu_usage_after = read_cpu_usage_usec(cpu_usage_path)
                        delta_cpu_usage_usec = cpu_usage_after - cpu_usage_before
                        cpu_count_end_time = time.monotonic()
                        elapsed_seconds = cpu_count_end_time - cpu_count_star_time
                        if elapsed_seconds > 0:
                            average_cores = (delta_cpu_usage_usec / 1_000_000) / elapsed_seconds
                            LOG.info(
                                'Container CPU during %s: delta=%d us, elapsed=%.9f s, average=%.6f cores',
                                request.name, delta_cpu_usage_usec, elapsed_seconds, average_cores,
                            )
                except (OSError, ValueError) as exc:
                    LOG.warning('Could not read cpu.stat: %s',exc)

                try:
                    peak_path = Path("/sys/fs/cgroup/memory.peak")
                    memory_peak_bytes= int(peak_path.read_text())
                    memory_peak_mib = memory_peak_bytes / 1024 /1024
                    LOG.info('Memory_peak when %s finished：%.2f MiB', request.name, memory_peak_mib)
                except (OSError, ValueError) as exc:
                    LOG.warning('Could not read memory.peak: %s',exc)

                if isinstance(result, bytes):
                    LOG.info('Executed %s: binary result (%d bytes)', request.name, len(result))
                    return function_pb2.FunctionResponse(binary_result=result)
                LOG.info('Executed %s: result=%r', request.name, result)
                return function_pb2.FunctionResponse(result=result)
            except TimeoutError:
                await context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, 'Function execution timed out')
            except Exception as exc:
                LOG.exception('Function execution failed')
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))


async def serve(port, code_path):
    provider = setup_tracing('function')
    server = grpc.aio.server(options=[('grpc.max_receive_message_length', -1)])
    try:
        runtime = FunctionRuntimeServicer(code_path, package_required=os.getenv('FUNCTION_PACKAGE_REQUIRED') == '1')
        function_pb2_grpc.add_FunctionRuntimeServicer_to_server(runtime, server)
        if not server.add_insecure_port(f'0.0.0.0:{port}'):
            raise RuntimeError(f'Cannot bind gRPC port {port}')
        await server.start()
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        LOG.info('NDN interpreter runtime listening on %s', port)
        try:
            await stop.wait()
        finally:
            await server.stop(grace=2)
    finally:
        if provider is not None:
            provider.shutdown()

def read_cpu_usage_usec(path):
    for line in path.read_text().splitlines():
        key, value = line.split()
        if key == "usage_usec":
            return int(value)
    raise ValueError("usage_usec is missing from cpu.stat")


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO)
    asyncio.run(serve(
        sys.argv[1] if len(sys.argv) > 1 else '50051',
        sys.argv[2] if len(sys.argv) > 2 else os.getenv('FUNCTION_CODE_PATH', '/app/func.ndn')))
