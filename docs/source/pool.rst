Abstract connection pool
========================

``aiomisc.PoolBase`` is an abstract class for implementing connection pools.

By default, each checkout adds a connection until the pool reaches
``maxsize``, even if an idle connection is available. Pass ``lazy_growth=True``
to reuse idle connections first. In this mode, the pool grows only when
no idle connection is available and the pool is below ``maxsize``.


Example for ``aioredis``:

.. code-block:: python

    import asyncio
    import aioredis
    import aiomisc


    class RedisPool(aiomisc.PoolBase):
        def __init__(self, uri, maxsize=10, recycle=60):
            super().__init__(maxsize=maxsize, recycle=recycle, lazy_growth=True)
            self.uri = uri

        async def _create_instance(self):
            return await aioredis.create_redis(self.uri)

        async def _destroy_instance(self, instance: aioredis.Redis):
            instance.close()
            await instance.wait_closed()

        async def _check_instance(self, instance: aioredis.Redis):
            try:
                await asyncio.wait_for(instance.ping(1), timeout=0.5)
            except:
                return False

            return True


    async def main():
        async with RedisPool("redis://localhost") as pool:
            async with pool.acquire() as connection:
                await connection.set("foo", "bar")

            async with pool.acquire() as connection:
                print(await connection.get("foo"))


    asyncio.run(main())


Closing a pool
--------------

Call ``await pool.close()`` when the pool is no longer needed. Closing a
pool rejects new and waiting checkouts with ``RuntimeError``. Instances
still being created or checked are discarded by the checkout when its
hook finishes.

By default, closing destroys both idle and borrowed instances. Returning
an instance after shutdown does not put it back into circulation.
Concurrent calls to ``close()`` serialize cleanup. If the optional
``timeout`` expires during destruction, ``close()`` raises ``TimeoutError``
and stops its workers. Calling ``close()`` again retries unfinished cleanup.

To let borrowers finish, set the keyword-only ``grace_period`` in seconds.
The pool stops accepting checkouts immediately. When the grace period
expires, it destroys any instances still on loan. Set ``grace_period=None``
to wait indefinitely. The default is zero.

.. code-block:: python

    # Allow 30 seconds for returns, then up to 5 seconds for cleanup.
    await pool.close(grace_period=30, timeout=5)

Only the cleanup timeout raises ``TimeoutError``. Cancelling the wait for
returns or calling ``close()`` again without a grace period starts immediate
cleanup. A task that still holds an instance cannot wait for its own
return. Requesting a grace period from that task raises ``RuntimeError``
before closing the pool. Exit the checkout first or call ``close()`` from
a separate task.
