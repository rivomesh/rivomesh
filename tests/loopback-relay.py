#!/usr/bin/env python3
"""Run a disposable loopback TCP relay for connection-loss fixtures."""
import argparse
import asyncio


async def copy(reader, writer):
    while data := await reader.read(65_536):
        writer.write(data)
        await writer.drain()


async def serve(port, upstream):
    async def relay(client_reader, client_writer):
        try:
            server_reader, server_writer = await asyncio.open_connection('127.0.0.1', upstream)
            try:
                print('UPSTREAM_CONNECTED', flush=True)
                tasks = (asyncio.create_task(copy(client_reader, server_writer)),
                         asyncio.create_task(copy(server_reader, client_writer)))
                await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            finally:
                server_writer.close()
        except OSError:
            pass
        finally:
            client_writer.close()

    server = await asyncio.start_server(relay, '127.0.0.1', port)
    async with server:
        print('READY', flush=True)
        await server.serve_forever()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('listen', type=int)
    parser.add_argument('upstream', type=int)
    options = parser.parse_args()
    asyncio.run(serve(options.listen, options.upstream))
