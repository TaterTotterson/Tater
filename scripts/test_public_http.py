"""Redirect, DNS-pinning and bounded download security regressions (no network)."""
from email.message import Message
import io
from pathlib import Path
import socket
import tempfile
import unittest
from unittest import mock

from tater.runtime import public_http as web


def answers(address='93.184.215.14'):
    family=socket.AF_INET6 if ':' in address else socket.AF_INET
    target=(address,443,0,0) if family==socket.AF_INET6 else (address,443)
    return [(family,socket.SOCK_STREAM,6,'',target)]


class Response:
    def __init__(self,status=200,body=b'hello',**headers):
        self.status=status;self.body=io.BytesIO(body);self.headers=Message();self.closed=False
        for key,value in headers.items(): self.headers[key.replace('_','-')]=str(value)
    def read1(self,size): return self.body.read(size)
    def close(self): self.closed=True


class PublicHttpTests(unittest.TestCase):
    def setUp(self):
        self.resolver=mock.patch.object(web.socket,'getaddrinfo',return_value=answers()).start()
        self.addCleanup(mock.patch.stopall)

    def connections(self,responses):
        created=[]
        def make(host,port,addresses,**kwargs):
            connection=mock.Mock(transport_socket=None)
            connection.getresponse.return_value=responses[len(created)]
            created.append((host,addresses,kwargs,connection))
            return connection
        mock.patch.object(web,'_PinnedConnection',side_effect=make).start()
        return created

    def test_private_mixed_and_mapped_addresses_are_rejected_before_connecting(self):
        connect=mock.patch.object(web,'_PinnedConnection').start()
        for value in ('127.0.0.1','10.1.2.3','169.254.169.254','::1','::ffff:127.0.0.1','0.0.0.0','224.0.0.1'):
            self.resolver.return_value=answers(value)
            with self.assertRaises(ValueError): web.public_get('https://public.example/file')
        self.resolver.return_value=answers()+answers('192.168.1.1')
        with self.assertRaises(ValueError): web.public_get('https://public.example/file')
        connect.assert_not_called()

    def test_redirect_to_private_host_is_rejected_before_a_second_connection(self):
        created=self.connections([Response(302,Location='http://localhost/private')])
        self.resolver.side_effect=[answers(),answers('127.0.0.1')]
        with self.assertRaises(ValueError): web.public_get('http://public.example/file')
        self.assertEqual(len(created),1)
        created[0][3].close.assert_called_once()

    def test_https_redirect_cannot_downgrade_and_redirect_loops_are_bounded(self):
        created=self.connections([Response(302,Location='http://other.example/file')])
        with self.assertRaises(ValueError): web.public_get('https://public.example/file')
        self.assertEqual(len(created),1)
        mock.patch.stopall()
        self.resolver=mock.patch.object(web.socket,'getaddrinfo',return_value=answers()).start()
        created=self.connections([Response(302,Location='/again') for _ in range(web.MAX_REDIRECTS+1)])
        with self.assertRaises(ValueError): web.public_get('http://public.example/file')
        self.assertEqual(len(created),web.MAX_REDIRECTS+1)

    def test_dns_answer_is_pinned_and_tls_verifies_the_original_hostname(self):
        normalized,scheme,host,port,destinations=web._destination('https://public.example/file')
        self.resolver.return_value=answers('127.0.0.1')
        raw=mock.Mock()
        mock.patch.object(web.socket,'socket',return_value=raw).start()
        context=mock.patch.object(web.ssl,'create_default_context').start().return_value
        connection=web._PinnedConnection(host,port,destinations,secure=True,timeout=5)
        connection.connect()
        self.resolver.assert_called_once()
        raw.connect.assert_called_once_with(('93.184.215.14',443))
        context.wrap_socket.assert_called_once_with(raw,server_hostname='public.example')

    def test_public_redirect_download_succeeds_and_does_not_forward_credentials(self):
        created=self.connections([Response(302,Location='/final'),Response(body=b'public content',Content_Type='text/plain')])
        with web.public_get('https://public.example/start',headers={'Cookie':'private','Authorization':'private','Host':'localhost'}) as response:
            self.assertEqual(response.url,'https://public.example/final')
            self.assertEqual(b''.join(response.iter_content()),b'public content')
        for _host,_addresses,_kwargs,connection in created:
            headers=connection.request.call_args.kwargs['headers']
            self.assertNotIn('Cookie',headers);self.assertNotIn('Authorization',headers);self.assertNotIn('Host',headers)
            self.assertEqual(headers['Accept-Encoding'],'identity')

    def test_stream_limit_preserves_existing_destination_and_removes_partial_file(self):
        self.connections([Response(body=b'x'*20)])
        with tempfile.TemporaryDirectory() as temporary:
            destination=Path(temporary)/'existing.txt';destination.write_text('keep me')
            with self.assertRaises(ValueError): web.download_public_file('https://public.example/file',destination,max_bytes=10)
            self.assertEqual(destination.read_text(),'keep me')
            self.assertEqual(list(destination.parent.iterdir()),[destination])

    def test_content_length_limit_is_checked_before_reading_or_creating_a_file(self):
        response=Response(Content_Length='200')
        self.connections([response])
        with tempfile.TemporaryDirectory() as temporary:
            destination=Path(temporary)/'large'
            with self.assertRaises(ValueError): web.download_public_file('https://public.example/file',destination,max_bytes=10)
            self.assertFalse(destination.exists())
            self.assertEqual(response.body.tell(),0)

    def test_successful_atomic_download_reports_correct_content_and_hash(self):
        self.connections([Response(body=b'abc',Content_Type='text/plain')])
        with tempfile.TemporaryDirectory() as temporary:
            destination=Path(temporary)/'data'
            result=web.download_public_file('https://public.example/file',destination,max_bytes=3)
            self.assertEqual(destination.read_bytes(),b'abc')
            self.assertEqual(result['bytes'],3)
            self.assertEqual(result['sha256'],'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad')

    def test_non_http_credentials_and_control_characters_are_rejected(self):
        for value in ('file:///etc/passwd','ftp://public.example/file','https://user:password@public.example/file','https://public.example/\r\nHost: localhost'):
            with self.assertRaises(ValueError): web.public_get(value)
        self.resolver.assert_not_called()


if __name__=='__main__': unittest.main()
