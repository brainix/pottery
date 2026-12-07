# --------------------------------------------------------------------------- #
#   test_base.py                                                              #
#                                                                             #
#   Copyright © 2015-2026, Rajiv Bakulesh Shah, original author.              #
#                                                                             #
#   Licensed under the Apache License, Version 2.0 (the "License");           #
#   you may not use this file except in compliance with the License.          #
#   You may obtain a copy of the License at:                                  #
#       http://www.apache.org/licenses/LICENSE-2.0                            #
#                                                                             #
#   Unless required by applicable law or agreed to in writing, software       #
#   distributed under the License is distributed on an "AS IS" BASIS,         #
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.  #
#   See the License for the specific language governing permissions and       #
#   limitations under the License.                                            #
# --------------------------------------------------------------------------- #


import gc
import unittest.mock
from typing import Generator

import pytest
from redis import Redis
from redis.cluster import ClusterNode
from redis.cluster import RedisCluster
from redis.exceptions import RedisClusterException

from pottery import RandomKeyError
from pottery import RedisDict
from pottery.base import Iterable_
from pottery.base import Primitive
from pottery.base import _Comparable
from pottery.base import _Pipelined
from pottery.base import random_key


class TestRandomKey:
    @staticmethod
    def test_random_key_raises_typeerror_for_invalid_num_tries(redis: Redis) -> None:
        with pytest.raises(TypeError):
            random_key(redis=redis, num_tries=3.0)  # type: ignore

    @staticmethod
    def test_random_key_raises_valueerror_for_invalid_num_tries(redis: Redis) -> None:
        with pytest.raises(ValueError):
            random_key(redis=redis, num_tries=-1)

    @staticmethod
    def test_random_key_raises_randomkeyerror_when_no_tries_left(redis: Redis) -> None:
        with pytest.raises(RandomKeyError), \
             unittest.mock.patch.object(redis, 'exists') as exists:
            exists.return_value = True
            random_key(redis=redis)


class TestCommon:
    @staticmethod
    def test_out_of_scope(redis: Redis) -> None:
        def scope() -> str:
            raj = RedisDict(redis=redis, hobby='music', vegetarian=True)
            assert redis.exists(raj.key)
            return raj.key

        key = scope()
        gc.collect()
        assert not redis.exists(key)

    @staticmethod
    def test_del(redis: Redis) -> None:
        raj = RedisDict(redis=redis, key='pottery:raj', hobby='music', vegetarian=True)
        nilika = RedisDict(redis=redis, key='pottery:nilika', hobby='music', vegetarian=True)
        luvh = RedisDict(redis=redis, key='luvh', hobby='bullying', vegetarian=False)

        with unittest.mock.patch.object(redis, 'unlink') as unlink:
            del raj
            gc.collect()
            unlink.assert_called_with('pottery:raj')
            unlink.reset_mock()

            del nilika
            unlink.assert_called_with('pottery:nilika')
            unlink.reset_mock()

            del luvh
            unlink.assert_not_called()

    @staticmethod
    def test_eq(redis: Redis) -> None:
        raj = RedisDict(redis=redis, key='pottery:raj', hobby='music', vegetarian=True)
        nilika = RedisDict(redis=redis, key='pottery:nilika', hobby='music', vegetarian=True)
        luvh = RedisDict(redis=redis, key='luvh', hobby='bullying', vegetarian=False)

        assert raj == raj
        assert raj == nilika
        assert raj == {'hobby': 'music', 'vegetarian': True}
        assert not raj == luvh
        assert not raj == None

    @staticmethod
    def test_ne(redis: Redis) -> None:
        raj = RedisDict(redis=redis, key='pottery:raj', hobby='music', vegetarian=True)
        nilika = RedisDict(redis=redis, key='pottery:nilika', hobby='music', vegetarian=True)
        luvh = RedisDict(redis=redis, key='luvh', hobby='bullying', vegetarian=False)

        assert not raj != raj
        assert not raj != nilika
        assert not raj != {'hobby': 'music', 'vegetarian': True}
        assert raj != luvh
        assert raj != None

    @staticmethod
    def test_randomkeyerror_raised(redis: Redis) -> None:
        raj = RedisDict(redis=redis, key='pottery:raj', hobby='music', vegetarian=True)

        with pytest.raises(RandomKeyError), \
             unittest.mock.patch.object(raj.redis, 'exists') as exists:
            exists.return_value = True
            raj._random_key()


class TestEncodable:
    @pytest.fixture
    @staticmethod
    def decoded_redis(redis_url: str) -> Generator[Redis, None, None]:
        redis = Redis.from_url(redis_url, socket_timeout=1, decode_responses=True)
        redis.flushdb()
        yield redis
        redis.flushdb()

    @staticmethod
    def test_decoded_responses(decoded_redis: Redis) -> None:
        'Ensure that Pottery still works if the Redis client decodes responses.'
        tel = RedisDict({'jack': 4098, 'sape': 4139}, redis=decoded_redis)  # type: ignore

        # Ensure that repr(tel) does not raise this exception:
        #
        # Traceback (most recent call last):
        #   File "/Users/rajiv.shah/Documents/Code/pottery/tests/test_base.py", line 139, in test_decoded_responses
        #     repr(tel)
        #   File "/Users/rajiv.shah/Documents/Code/pottery/pottery/dict.py", line 116, in __repr__
        #     dict_ = {self._decode(key): self._decode(value) for key, value in items}
        #   File "/Users/rajiv.shah/Documents/Code/pottery/pottery/dict.py", line 116, in <dictcomp>
        #     dict_ = {self._decode(key): self._decode(value) for key, value in items}
        #   File "/Users/rajiv.shah/Documents/Code/pottery/pottery/base.py", line 154, in _decode
        #     decoded: JSONTypes = json.loads(value.decode())
        # AttributeError: 'str' object has no attribute 'decode'
        repr(tel)


def _fake_keyslot(key: str) -> int:
    if '{' in key and '}' in key:
        start = key.index('{') + 1
        end = key.index('}', start)
        if end > start:
            key = key[start:end]
    return sum(key.encode('utf-8')) % 16384


class _FakeClusterPipeline:
    def __init__(
        self,
        store: dict[str, dict[bytes, bytes]],
        transaction: bool | None = None,
    ) -> None:
        self._store = store
        self._transaction = bool(transaction)
        self._slots: set[int] = set()
        self._ops: list[tuple[str, dict[str, str]]] = []

    def __enter__(self) -> '_FakeClusterPipeline':
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self._ops.clear()

    def __len__(self) -> int:
        return len(self._ops)

    def watch(self, *keys: str) -> bool:
        if not self._transaction:
            raise RedisClusterException(
                'method watch() is not supported outside of transactional context'
            )
        for key in keys:
            self._slots.add(_fake_keyslot(key))
        if len(self._slots) > 1:
            raise RedisClusterException(
                'All keys involved in a cluster transaction must map to the same slot'
            )
        return True

    def multi(self) -> None:
        if not self._transaction:
            raise RedisClusterException(
                'method multi() is not supported outside of transactional context'
            )

    def exists(self, key: str) -> int:
        self._slots.add(_fake_keyslot(key))
        return int(bool(self._store.get(key)))

    def hset(self, key: str, mapping: dict[str, str]) -> int:
        self._slots.add(_fake_keyslot(key))
        self._ops.append((key, mapping))
        return len(mapping)

    def execute(self) -> list[int]:
        if len(self._slots) > 1:
            raise RedisClusterException(
                'All keys involved in a cluster transaction must map to the same slot'
            )
        results: list[int] = []
        for key, mapping in self._ops:
            bucket = self._store.setdefault(key, {})
            for field, val in mapping.items():
                bucket[field.encode('utf-8')] = val.encode('utf-8')
            results.append(len(mapping))
        self._ops.clear()
        return results


def _make_fake_redis_cluster() -> Redis:
    store: dict[str, dict[bytes, bytes]] = {}
    cluster = object.__new__(RedisCluster)
    nodes = [ClusterNode('127.0.0.1', 7000), ClusterNode('127.0.0.1', 7001)]

    def hscan_iter(key: str) -> Generator[tuple[bytes, bytes], None, None]:
        yield from store.get(key, {}).items()

    setattr(cluster, 'get_nodes', lambda: nodes)
    setattr(cluster, 'keyslot', _fake_keyslot)
    setattr(
        cluster,
        'pipeline',
        lambda transaction=None, shard_hint=None: _FakeClusterPipeline(
            store, transaction
        ),
    )
    setattr(cluster, 'hgetall', lambda key: dict(store.get(key, {})))
    setattr(
        cluster,
        'hget',
        lambda key, field: store.get(key, {}).get(field.encode('utf-8')),
    )
    setattr(cluster, 'hlen', lambda key: len(store.get(key, {})))
    setattr(cluster, 'hscan_iter', hscan_iter)
    setattr(
        cluster,
        'unlink',
        lambda *keys: sum(1 for k in keys if store.pop(k, None) is not None),
    )
    return cluster  # type: ignore[return-value]


class TestPipelined:
    @staticmethod
    def test_abc_cant_be_instantiated():
        with pytest.raises(TypeError):
            _Pipelined()

    @staticmethod
    def test_redis_cluster_dict_update_and_comparison() -> None:
        cluster = _make_fake_redis_cluster()
        data = RedisDict(key='data:test', redis=cluster)
        data.update({'key': 'value'})  # type: ignore[arg-type]
        assert data['key'] == 'value'

        # Cross-slot update & equality on the same RedisCluster avoid cross-slot watch errors
        other = RedisDict(key='other:slot', redis=cluster, extra=42)
        data.update(other)
        assert data.to_dict() == {'key': 'value', 'extra': 42}
        assert data != other

        # Same-slot containers on the same RedisCluster share a transaction pipeline cleanly
        tag_a = RedisDict(key='{acct}:a', redis=cluster, x=1)
        tag_b = RedisDict(key='{acct}:b', redis=cluster, x=1)
        assert tag_a == tag_b


class TestComparable:
    @staticmethod
    def test_abc_cant_be_instantiated() -> None:
        with pytest.raises(TypeError):
            _Comparable()  # type: ignore


class TestIterable:
    @staticmethod
    def test_abc_cant_be_instantiated() -> None:
        with pytest.raises(TypeError):
            Iterable_()  # type: ignore

    @staticmethod
    def test_iter(redis: Redis) -> None:
        garbage = RedisDict(redis=redis)
        for num in range(1024):
            garbage[num] = num
        assert set(iter(garbage)) == set(range(1024))


class TestPrimitive:
    @staticmethod
    def test_abc_cant_be_instantiated() -> None:
        with pytest.raises(TypeError):
            Primitive(key='abc')  # type: ignore
