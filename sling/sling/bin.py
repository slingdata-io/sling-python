import os, sys, platform, ssl, urllib.error, urllib.request, tarfile, zipfile, tempfile, stat, warnings
from pathlib import Path
from typing import Optional

#################################################################
# Logic to download and cache the proper binary for the respective 
# operating systems and architecture. Binaries are downloaded from
# GitHub releases on first use and cached locally.

def get_platform_info():
    """Get platform and architecture info for binary selection"""
    system = platform.system()
    machine = platform.machine()
    
    if system == 'Linux':
        if machine == 'aarch64':
            return 'linux', 'arm64', 'sling_linux_arm64.tar.gz', 'sling'
        else:
            return 'linux', 'amd64', 'sling_linux_amd64.tar.gz', 'sling'
    elif system == 'Windows':
        if machine == 'ARM64':
            # return 'windows', 'arm64', 'sling_windows_arm64.tar.gz', 'sling.exe' # there is no arm64 bin
            return 'windows', 'arm64', 'sling_windows_amd64.tar.gz', 'sling.exe'
        else:
            return 'windows', 'amd64', 'sling_windows_amd64.tar.gz', 'sling.exe'
    elif system == 'Darwin':
        if machine == 'arm64':
            return 'darwin', 'arm64', 'sling_darwin_arm64.tar.gz', 'sling'
        else:
            return 'darwin', 'amd64', 'sling_darwin_amd64.tar.gz', 'sling'
    else:
        raise RuntimeError(f"Unsupported platform: {system} {machine}")

def get_binary_cache_dir(version: str):
    """Get the directory where binaries are cached"""
    # Check for SLING_HOME_DIR environment variable, otherwise use default
    sling_home = os.getenv('SLING_HOME_DIR')
    if sling_home:
        home_dir = Path(sling_home)
    else:
        home_dir = Path.home() / '.sling'
    cache_dir = home_dir / 'bin' /  'sling' / version
    cache_dir.mkdir(parents=True, exist_ok=True)
    return cache_dir

_INSECURE_ENV = 'SLING_INSECURE_DOWNLOAD'
_TRUE_VALUES = ('true', '1', 'yes')

_CERT_ERROR_MESSAGE = """SSL certificate verification failed for {url}
Reason: {reason}
Sling did not download the binary, because it cannot verify the server certificate.
Do one of these steps, then try again:
  - macOS with Python from python.org: run "Install Certificates.command" in the folder "/Applications/{python_dir}".
  - Set SSL_CERT_FILE to the path of a CA bundle file (PEM format) that your network trusts.
  - Install certifi: pip install certifi. Sling then uses the certifi CA bundle.
  - Install sling from a source that has valid certificates, and set SLING_BINARY to the path of the sling binary.
  - Set SLING_INSECURE_DOWNLOAD=true to download with no certificate verification. This is not safe: an attacker on the network can replace the binary."""

_INSECURE_WARNING = """WARNING: You set SLING_INSECURE_DOWNLOAD=true. Sling downloads the binary from {url} with no SSL certificate verification.
This is not safe: an attacker on the network can replace the binary.
To correct the certificate problem, run "Install Certificates.command" (macOS, Python from python.org), set SSL_CERT_FILE, or run pip install certifi. Then remove SLING_INSECURE_DOWNLOAD."""

def insecure_download_enabled() -> bool:
    """Return True if the user allows a download with no certificate check"""
    return os.getenv(_INSECURE_ENV, '').strip().lower() in _TRUE_VALUES

def _is_cert_error(e: BaseException) -> bool:
    """Return True if e is a certificate verification error"""
    if isinstance(e, ssl.SSLCertVerificationError):
        return True
    return isinstance(e, urllib.error.URLError) and isinstance(e.reason, ssl.SSLCertVerificationError)

def _certifi_context() -> Optional[ssl.SSLContext]:
    """Return an SSL context with the certifi CA bundle, or None if certifi is not installed"""
    try:
        import certifi
    except ImportError:
        return None
    return ssl.create_default_context(cafile=certifi.where())

def _download_archive(url: str) -> bytes:
    """Download url with certificate verification. Skip it only if the user allows it."""
    def fetch(context: ssl.SSLContext) -> bytes:
        with urllib.request.urlopen(url, context=context) as response:
            return response.read()

    last_error = None
    try:
        return fetch(ssl.create_default_context())
    except Exception as e:
        if not _is_cert_error(e):
            raise
        last_error = e

    certifi_context = _certifi_context()
    if certifi_context is not None:
        try:
            return fetch(certifi_context)
        except Exception as e:
            if not _is_cert_error(e):
                raise
            last_error = e

    if insecure_download_enabled():
        print(_INSECURE_WARNING.format(url=url), file=sys.stderr)
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        return fetch(context)

    reason = last_error.reason if isinstance(last_error, urllib.error.URLError) else last_error
    python_dir = f"Python {sys.version_info.major}.{sys.version_info.minor}"
    raise RuntimeError(_CERT_ERROR_MESSAGE.format(url=url, reason=reason, python_dir=python_dir)) from last_error

def download_binary(version: str) -> str:
    """Download the sling binary for the current platform"""
    system, arch, archive_name, binary_name = get_platform_info()
    
    # Ensure version has 'v' prefix for non-latest versions
    if version != 'latest' and not version.startswith('v'):
        version = 'v' + version
    
    cache_dir = get_binary_cache_dir(version)
    binary_path = cache_dir / binary_name
    
    # If binary already exists, return it (may have been downloaded during pip install)
    if binary_path.exists():
        return str(binary_path)
    
    # Download from GitHub releases
    if version == 'latest':
        github_url = f"https://github.com/slingdata-io/sling-cli/releases/latest/download/{archive_name}"
    else:
        github_url = f"https://github.com/slingdata-io/sling-cli/releases/download/{version}/{archive_name}"
    
    try:
        print(f"Downloading sling binary ({version}) for {system}/{arch}...")
        
        archive = _download_archive(github_url)
        with tempfile.NamedTemporaryFile(delete=False, suffix='.tar.gz') as tmp_file:
            tmp_file.write(archive)
            tmp_file_path = tmp_file.name
        
        # Extract binary from archive
        try:
            if archive_name.endswith('.tar.gz'):
                with tarfile.open(tmp_file_path, 'r:gz') as tar:
                    # Find the binary in the archive
                    for member in tar.getmembers():
                        if member.name == binary_name or member.name.endswith(f'/{binary_name}'):
                            # Extract to cache directory
                            member.name = binary_name  # Rename to just the binary name
                            tar.extract(member, cache_dir)
                            break
                    else:
                        raise RuntimeError(f"Binary {binary_name} not found in archive")
            elif archive_name.endswith('.zip'):
                with zipfile.ZipFile(tmp_file_path, 'r') as zip_file:
                    # Find the binary in the archive
                    for name in zip_file.namelist():
                        if name == binary_name or name.endswith(f'/{binary_name}'):
                            # Extract to cache directory
                            with zip_file.open(name) as source:
                                with open(binary_path, 'wb') as target:
                                    target.write(source.read())
                            break
                    else:
                        raise RuntimeError(f"Binary {binary_name} not found in archive")
        finally:
            # Clean up temporary file
            os.unlink(tmp_file_path)
        
        # Make binary executable
        if binary_path.exists():
            binary_path.chmod(binary_path.stat().st_mode | stat.S_IEXEC)
            return str(binary_path)
        else:
            raise RuntimeError("Failed to extract binary from archive")
            
    except Exception as e:
        warnings.warn(f"Failed to download sling binary: {e}")
        raise RuntimeError(f"Could not download sling binary for {system}/{arch}: {e}")

def get_sling_version():
    """Get the sling version from package metadata or environment"""
    # First check environment variable
    version = os.getenv("SLING_VERSION")
    if version:
        return version
    
    # Try to get from package metadata
    try:
        from importlib.metadata import version as pkg_version
        version = pkg_version('sling')
        # Map dev versions to latest
        if 'dev' in version or version == '0.0.0':
            return 'latest'
        # Strip post suffix (e.g., 1.4.10.post2 -> 1.4.10)
        if '.post' in version:
            version = version.split('.post')[0]
        return version
    except Exception:
        pass
    
    # Try to read from VERSION file
    try:
        version_file = Path(__file__).parent.parent / 'VERSION'
        if version_file.exists():
            version = version_file.read_text().strip()
            # Map dev versions to latest
            if 'dev' in version or version == '0.0.0':
                return 'latest'
            # Strip post suffix
            if '.post' in version:
                version = version.split('.post')[0]
            return version
    except Exception:
        pass
    
    # Default to latest
    return 'latest'

# Set on PATH fallback, so that a child process which is this wrapper does not fall back again.
_PATH_FALLBACK_ENV = '_SLING_PYTHON_PATH_FALLBACK'

def is_wrapper_launcher(path: str):
    """Return True if path is the `sling` console script of this Python package"""
    import sysconfig
    scripts_dirs = {os.path.dirname(sys.executable)}
    for scheme in (None, f'{os.name}_user'):
        try:
            scripts_dirs.add(sysconfig.get_path('scripts', scheme) if scheme else sysconfig.get_path('scripts'))
        except KeyError:
            pass
    norm = lambda p: os.path.normcase(os.path.realpath(p))
    real_path = os.path.realpath(path)
    if norm(os.path.dirname(real_path)) in {norm(d) for d in scripts_dirs if d}:
        return True
    try:
        with open(real_path, 'rb') as f:
            return f.read(2) == b'#!'  # the Go binary is never a script
    except OSError:
        return False

def find_binary_in_path():
    """Find the sling Go binary in PATH, skipping this wrapper's launcher"""
    import shutil
    for dir in os.getenv('PATH', '').split(os.pathsep):
        path = shutil.which('sling', path=dir) if dir else None
        if path and not is_wrapper_launcher(path):
            return path
    return None

# Get binary path - either from environment variable or download
SLING_BIN = os.getenv("SLING_BINARY")

if not SLING_BIN:
    try:
        version = get_sling_version()
        SLING_BIN = download_binary(version)
    except Exception as e:
        SLING_BIN = None if os.getenv(_PATH_FALLBACK_ENV) else find_binary_in_path()
        if not SLING_BIN:
            raise RuntimeError(f"Could not locate or download sling binary: {e}\nSet SLING_BINARY to the sling binary path.")
        os.environ[_PATH_FALLBACK_ENV] = '1'

