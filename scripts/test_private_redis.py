"""Private Redis authentication, permissions, persistence and upgrade regressions."""
from __future__ import annotations
import json
import os
from pathlib import Path
import stat
import tempfile
import subprocess
import threading
import time
import unittest
from unittest import mock

from tater.runtime import redis as runtime, redis_private

BINARY = str(Path(__file__).resolve().parents[1] / 'macos/Tater/build/security-redis/bin/redis-server')


class CredentialTests(unittest.TestCase):
    def test_credentials_are_random_private_stable_and_not_replaced_when_corrupt(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            a = redis_private.security_paths(root/'one/dump.rdb', root/'runtime')['auth_path']
            b = redis_private.security_paths(root/'two/dump.rdb', root/'runtime')['auth_path']
            first = redis_private.credentials(a)
            self.assertEqual(first, redis_private.credentials(a))
            self.assertNotEqual(first, redis_private.credentials(b))
            self.assertEqual(stat.S_IMODE(a.stat().st_mode), 0o600)
            self.assertEqual(stat.S_IMODE(a.parent.stat().st_mode), 0o700)
            a.write_text('{}')
            with self.assertRaises(ValueError): redis_private.credentials(a)
            self.assertEqual(a.read_text(), '{}')

    def test_credential_symlinks_are_never_followed(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            paths = redis_private.security_paths(root/'dump.rdb',root/'runtime')
            paths['auth_path'].parent.mkdir(parents=True)
            target=root/'other';target.write_text('unrelated')
            paths['auth_path'].symlink_to(target)
            with self.assertRaises(OSError): redis_private.credentials(paths['auth_path'])
            self.assertEqual(target.read_text(),'unrelated')

    def test_security_floor_does_not_accept_unpatched_newer_branches(self):
        for version in ('6.2.14','6.2.20','7.2.11','8.0.0','8.2.2','8.4.0'):
            self.assertFalse(redis_private.supported_version(version),version)
        for version in ('6.2.24','7.2.17','8.12.1'):
            self.assertTrue(redis_private.supported_version(version),version)


@unittest.skipUnless(Path(BINARY).is_file(), 'Build the pinned Redis runtime first')
class PrivateServerTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(prefix='tater-private-redis-test-')
        self.root=Path(self.temp.name)
        self.patches=[mock.patch.dict(os.environ,{'TATER_REDIS_SERVER_BIN':BINARY,'TATER_REDIS_USE_UNIX_SOCKET':'true','TATER_REDIS_AOF_AUTO_COMPACT':'0','TATER_REDIS_START_TIMEOUT_SECONDS':'10'}),
                      mock.patch.object(runtime,'_RUNTIME_DIR',self.root/'runtime')]
        for patch in self.patches: patch.start()
        self.config=runtime._normalize_config({'mode':'internal','data_path':str(self.root/'data/dump.rdb')},allow_empty_host=True)
        self.paths=runtime._internal_redis_paths(self.config)
        self.client=None

    def tearDown(self):
        if self.client: self.client.close()
        runtime.shutdown_internal_redis()
        for patch in reversed(self.patches): patch.stop()
        self.temp.cleanup()

    def start(self):
        kwargs=runtime._internal_client_kwargs(self.config,decode_responses=True)
        self.client=runtime.redis.Redis(**kwargs)
        self.assertTrue(self.client.ping())
        return kwargs

    def test_default_socket_has_no_tcp_listener_and_rejects_anonymous_and_wrong_logins(self):
        kwargs=self.start()
        self.assertNotIn('port',kwargs)
        self.assertEqual(self.client.info('server')['tcp_port'],0)
        self.assertEqual(self.client.info('server')['redis_version'],'6.2.24')
        for auth in ({},{'username':kwargs['username'],'password':'incorrect'}):
            with runtime.redis.Redis(unix_socket_path=kwargs['unix_socket_path'],protocol=2,**auth) as anonymous:
                with self.assertRaises(runtime.redis.exceptions.AuthenticationError): anonymous.ping()
        self.assertEqual(stat.S_IMODE(self.paths['socket_path'].stat().st_mode),0o700)
        self.assertEqual(stat.S_IMODE(self.paths['socket_path'].parent.stat().st_mode),0o700)
        text=self.paths['config_path'].read_text()
        self.assertNotIn(kwargs['password'],text)
        self.assertIn('user default off',text)
        self.assertNotEqual(self.paths['config_path'].parent,self.paths['data_dir'])
        self.assertEqual(self.paths['config_path'].parent,self.paths['auth_path'].parent)
        self.assertNotIn(kwargs['password'],repr(runtime._INTERNAL_REDIS_INFO))
        self.assertNotIn(kwargs['password'],repr(runtime._INTERNAL_REDIS_PROCESS.args))
        with self.assertRaises(runtime.redis.exceptions.NoPermissionError): self.client.acl_getuser('default')

    def test_authentication_survives_restart_and_preserves_aof_data_and_lua_locks(self):
        first=self.start()
        self.client.set('test:private-persistence','kept')
        with self.client.lock('test:mutex',timeout=5,blocking_timeout=1):
            self.client.hset('test:hash',mapping={'field':'value'})
        runtime.shutdown_internal_redis()
        self.client.close()
        second=self.start()
        self.assertEqual(first['password'],second['password'])
        self.assertEqual(self.client.get('test:private-persistence'),'kept')
        self.assertEqual(self.client.hget('test:hash','field'),'value')

    def test_cached_health_uses_authentication_without_restarting(self):
        self.start()
        pid=runtime._INTERNAL_REDIS_INFO['pid']
        for _ in range(3): self.assertEqual(runtime._ensure_internal_redis_server_locked(self.config)['pid'],pid)

    def test_legacy_tcp_migration_preserves_data_and_closes_the_old_listener(self):
        self.paths['data_dir'].mkdir(parents=True)
        port=runtime._allocate_loopback_port()
        legacy_config=self.paths['data_dir']/'redis.conf'
        legacy_config.write_text('\n'.join([
            'bind 127.0.0.1',f'port {port}','protected-mode yes',
            f'dir "{self.paths["data_dir"]}"', 'dbfilename dump.rdb',
            f'pidfile "{self.paths["data_dir"] / "redis.pid"}"', 'appendonly yes','save ""',
        ])+'\n')
        process=subprocess.Popen([BINARY,str(legacy_config)],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        # A discovered process is normally an orphan reaped by the OS. Reap this
        # fixture's child as soon as the migration shuts it down.
        reaper=threading.Thread(target=process.wait,daemon=True);reaper.start()
        try:
            legacy=runtime.redis.Redis(host='127.0.0.1',port=port,protocol=2)
            for _ in range(100):
                try:
                    if legacy.ping(): break
                except runtime.redis.RedisError: time.sleep(.05)
            else: self.fail('Legacy fixture did not become ready')
            legacy.set('legacy:preserved','yes')
            legacy.close()
            runtime._write_internal_redis_port(self.paths['data_dir']/'redis.port',port)
            self.start()
            reaper.join(5)
            self.assertIsNotNone(process.poll())
            self.assertEqual(self.client.get('legacy:preserved'),'yes')
            with runtime.redis.Redis(host='127.0.0.1',port=port,socket_connect_timeout=.2,socket_timeout=.2) as old:
                with self.assertRaises(runtime.redis.exceptions.ConnectionError): old.ping()
        finally:
            if process.poll() is None: process.terminate();reaper.join(5)

    def test_explicit_tcp_override_still_requires_generated_credentials(self):
        with mock.patch.dict(os.environ,{'TATER_REDIS_USE_UNIX_SOCKET':'false'}):
            kwargs=self.start()
            with runtime.redis.Redis(host=kwargs['host'],port=kwargs['port']) as anonymous:
                with self.assertRaises(runtime.redis.exceptions.AuthenticationError): anonymous.ping()
            self.assertTrue(kwargs['password'])


if __name__=='__main__': unittest.main()
