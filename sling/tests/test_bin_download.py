"""Tests for the certificate checks of the binary download in sling/bin.py."""

import io
import os
import ssl
import sys
import tarfile
import types
import urllib.error
from unittest.mock import MagicMock

import pytest

import sling.bin as bin_mod
from sling.bin import get_platform_info

CERT_ERROR_MSG = '[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed'


def cert_error():
    return urllib.error.URLError(ssl.SSLCertVerificationError(1, CERT_ERROR_MSG))


def make_archive():
    binary_name = get_platform_info()[3]
    data = b'#!/bin/sh\necho fake\n'
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode='w:gz') as tar:
        info = tarfile.TarInfo(binary_name)
        info.size = len(data)
        info.mode = 0o644
        tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def response(body):
    resp = MagicMock()
    resp.__enter__.return_value.read.return_value = body
    return resp


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setenv('SLING_HOME_DIR', str(tmp_path))
    monkeypatch.delenv('SLING_INSECURE_DOWNLOAD', raising=False)
    monkeypatch.setitem(sys.modules, 'certifi', None)


@pytest.fixture
def urlopen(monkeypatch):
    """Patch urlopen. Set `.side_effect` to a list of results or errors."""
    mock = MagicMock()
    monkeypatch.setattr('urllib.request.urlopen', mock)
    return mock


def cached_binary(tmp_path):
    return [p for p in (tmp_path / 'bin').rglob(get_platform_info()[3]) if p.is_file()]


def contexts(urlopen):
    return [c.kwargs['context'] for c in urlopen.call_args_list]


def test_download_verifies_certificate(urlopen, tmp_path):
    urlopen.side_effect = [response(make_archive())]
    path = bin_mod.download_binary('1.0.0')
    assert os.access(path, os.X_OK)
    ctx, = contexts(urlopen)
    assert ctx.verify_mode == ssl.CERT_REQUIRED
    assert ctx.check_hostname is True


def test_cert_error_stops_with_clear_message(urlopen, tmp_path):
    urlopen.side_effect = [cert_error()]
    with pytest.raises(RuntimeError) as exc:
        bin_mod.download_binary('1.0.0')
    msg = str(exc.value)
    for text in ('Could not download sling binary for', 'SSL certificate verification failed',
                 'SLING_INSECURE_DOWNLOAD=true', 'Install Certificates.command',
                 'SSL_CERT_FILE', 'pip install certifi', 'SLING_BINARY'):
        assert text in msg
    assert urlopen.call_count == 1
    assert cached_binary(tmp_path) == []


def test_cert_error_retries_with_certifi(urlopen, monkeypatch, capsys):
    certifi_ctx = ssl.create_default_context()
    monkeypatch.setattr(bin_mod, '_certifi_context', lambda: certifi_ctx)
    urlopen.side_effect = [cert_error(), response(make_archive())]
    path = bin_mod.download_binary('1.0.0')
    assert os.access(path, os.X_OK)
    assert urlopen.call_count == 2
    ctx = contexts(urlopen)[1]
    assert ctx is certifi_ctx
    assert ctx.verify_mode == ssl.CERT_REQUIRED
    assert capsys.readouterr().err == ''


def test_cert_error_with_certifi_also_failing_stops(urlopen, monkeypatch):
    monkeypatch.setattr(bin_mod, '_certifi_context', lambda: ssl.create_default_context())
    urlopen.side_effect = [cert_error(), cert_error()]
    with pytest.raises(RuntimeError, match='SSL certificate verification failed'):
        bin_mod.download_binary('1.0.0')
    assert urlopen.call_count == 2


def test_certifi_context_none_without_certifi():
    assert bin_mod._certifi_context() is None


def test_certifi_context_uses_certifi_bundle(monkeypatch):
    fake = types.ModuleType('certifi')
    fake.where = lambda: '/fake/cacert.pem'
    monkeypatch.setitem(sys.modules, 'certifi', fake)
    create = MagicMock(return_value='ctx')
    monkeypatch.setattr(bin_mod.ssl, 'create_default_context', create)
    assert bin_mod._certifi_context() == 'ctx'
    create.assert_called_once_with(cafile='/fake/cacert.pem')


@pytest.mark.parametrize('value', ['true', 'TRUE', '1', 'yes', ' Yes '])
def test_insecure_env_downloads_with_warning(urlopen, monkeypatch, capsys, value):
    monkeypatch.setenv('SLING_INSECURE_DOWNLOAD', value)
    urlopen.side_effect = [cert_error(), response(make_archive())]
    path = bin_mod.download_binary('1.0.0')
    assert os.access(path, os.X_OK)
    assert urlopen.call_count == 2
    ctx = contexts(urlopen)[1]
    assert ctx.verify_mode == ssl.CERT_NONE
    assert ctx.check_hostname is False
    err = capsys.readouterr().err
    for text in ('SLING_INSECURE_DOWNLOAD=true', 'Install Certificates.command',
                 'SSL_CERT_FILE', 'pip install certifi'):
        assert text in err


@pytest.mark.parametrize('value', ['', 'false', '0', 'no', 'on'])
def test_insecure_env_other_values_stop(urlopen, monkeypatch, value):
    monkeypatch.setenv('SLING_INSECURE_DOWNLOAD', value)
    urlopen.side_effect = [cert_error()]
    with pytest.raises(RuntimeError):
        bin_mod.download_binary('1.0.0')
    assert urlopen.call_count == 1


def test_insecure_env_not_used_when_certificate_ok(urlopen, monkeypatch, capsys):
    monkeypatch.setenv('SLING_INSECURE_DOWNLOAD', 'true')
    urlopen.side_effect = [response(make_archive())]
    bin_mod.download_binary('1.0.0')
    assert urlopen.call_count == 1
    assert contexts(urlopen)[0].verify_mode == ssl.CERT_REQUIRED
    assert capsys.readouterr().err == ''


@pytest.mark.parametrize('error', [
    urllib.error.URLError(ssl.SSLError('handshake failure')),
    urllib.error.URLError('SSL: name resolution failed'),
    urllib.error.HTTPError('https://example.com/x', 404, 'Not Found', {}, None),
], ids=['ssl-error', 'ssl-string', 'http-404'])
def test_other_errors_do_not_fall_back(urlopen, monkeypatch, error):
    monkeypatch.setenv('SLING_INSECURE_DOWNLOAD', 'true')
    urlopen.side_effect = [error]
    with pytest.raises(RuntimeError) as exc:
        bin_mod.download_binary('1.0.0')
    assert urlopen.call_count == 1
    assert 'SLING_INSECURE_DOWNLOAD' not in str(exc.value)


def test_bare_cert_error_stops_with_clear_message(urlopen):
    urlopen.side_effect = [ssl.SSLCertVerificationError(1, CERT_ERROR_MSG)]
    with pytest.raises(RuntimeError, match='SSL certificate verification failed'):
        bin_mod.download_binary('1.0.0')


@pytest.mark.parametrize('error,expected', [
    (ssl.SSLCertVerificationError(1, CERT_ERROR_MSG), True),
    (urllib.error.URLError(ssl.SSLCertVerificationError(1, CERT_ERROR_MSG)), True),
    (urllib.error.URLError(ssl.SSLError('handshake failure')), False),
    (urllib.error.URLError('SSL: something'), False),
    (urllib.error.HTTPError('https://example.com/x', 404, 'Not Found', {}, None), False),
])
def test_is_cert_error(error, expected):
    assert bin_mod._is_cert_error(error) is expected
