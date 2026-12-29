import asyncio
import itertools
import json
import logging
from logging.handlers import TimedRotatingFileHandler
import subprocess
import tempfile
from typing import Dict, List, Optional, Any, Tuple, Union
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
import os
import signal
import atexit

mcp = MCPServer("xcode-index-mcp", instructions="""
This tool helps you browse and search through Xcode's project index store, which contains information about symbols in your codebase.

It only works on Xcode projects by loading an index file produced by Xcode in the Derived Data folder.

Use `load_index` with the project name to load the store. Ask if you do not know the project name.

When making changes to a symbol, e.g. a function definition, use search_pattern to get the USR ("Unified Symbol Resolution" - a unique identifier) for the symbol. Then use get_occurrances to find references. This will give you file paths and line numbers for each reference.

When requesting symbols from a file use the absoulute path.
     
Example prompt: Show me where "myFunction" is used in my Xcode project.
1. Use search_pattern to find the USR for "myFunction".
2. Use get_occurrences with the USR to find all references to "myFunction" in your codebase.
              
Example prompt: Show me where "myFunction", on line 45 of `source/myClass.swift` is used.
1. Use symbol_occurrences with the filepath and line number to get the USR for "myFunction".
2. Use get_occurrences with the USR to find all references to "myFunction" in your codebase.
              
Example prompt: Remove/rename/reorder/refactor myParameter in myFunction.
1. Use search_pattern to find the USR for "myFunction".
2. Use get_occurrences with the USR to find all references to "myFunction" and the definition. 
3. Remove/refactor the parameter from the definition and all references.
              
Example prompt: refactor the initializer of myClass.
1. Use search_pattern to find the USR for "myClass".
2. Use get_occurrences with the USR to find the definition of "myClass".
3. Use rg -n to search for the initializer in the class's filepath
4. Use symbol_occurrences with the filepath and line number to get the USR for the initializer.
5. Use get_occurrences with the USR to find all references to the initializer.
6. Refactor the intializer in the class and all references.
              
Example prompt: Refactor myProperty in myClass.
1. Use search_pattern to find filepath for "myClass".
2. Use `rg -n` to search for the property in the class's filepath
3. Use symbol_occurrences with the filepath and line number to get the USR for the property.
4. Use get_occurrences with the USR to find all references to the property.
5. Refactor the property in the class and all references.
""")

# Log directory and file setup
log_dir = os.path.join(os.path.expanduser("~"), ".local", "state", "goose", "logs", "mcps")
os.makedirs(log_dir, exist_ok=True)
log_file = os.path.join(log_dir, "xcode_index_mcp.log")

# Longest answer line accepted from the Swift service. The largest answer measured on a real
# project was 12.9 MB; the limit only bounds the memory one answer can take.
RESPONSE_LIMIT_BYTES = 64 * 1024 * 1024
# Time for a new Swift service process to accept a connection (measured: 0.03 s).
START_TIMEOUT_SECONDS = 10
# Time for one query, from writing the request to the end of the answer (measured: up to 0.6 s).
QUERY_TIMEOUT_SECONDS = 30
# Time to load an index. The service blocks while it scans the store ("up to 30 seconds").
LOAD_TIMEOUT_SECONDS = 300

LOAD_METHOD = "is_available"

DIRECTORY_PREFIX = "xcode-index-mcp-"
SOCKET_NAME = "service.sock"
# macOS takes socket paths of up to 104 bytes, including the final NUL.
SOCKET_PATH_LIMIT_BYTES = 103


class SessionIntactError(ToolError):
    """An error that leaves the session usable: the service itself reported it in a complete
    answer to this request, or the request was refused before anything was sent."""


class ServerDirectory:
    """Private directory of this server. It holds the socket and the index database of its Swift service.

    A cleaner process removes it. It waits for the end of a pipe whose write end, `link`, is held
    only by this server and the services it starts. So it acts once all of them are gone, however
    they ended (SIGKILL included), and never while one of them could still write here.
    """

    def __init__(self):
        base = tempfile.gettempdir()
        random_part = 8  # what mkdtemp adds to the prefix
        if len(os.fsencode(os.path.join(base, DIRECTORY_PREFIX, SOCKET_NAME))) + random_part > SOCKET_PATH_LIMIT_BYTES:
            base = "/tmp"
        self.path = tempfile.mkdtemp(prefix=DIRECTORY_PREFIX, dir=base)  # mode 0700
        self.socket_path = os.path.join(self.path, SOCKET_NAME)
        self.database_path = os.path.join(self.path, "index")
        wait_end, self.link = os.pipe()
        try:
            # Its own session, so that signals to the server's process group do not reach it
            self.cleaner = subprocess.Popen(
                ["/bin/sh", "-c", 'read -r _; exec /bin/rm -rf -- "$1"', "sh", self.path],
                stdin=wait_end, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        except BaseException:
            self.release()
            os.rmdir(self.path)
            raise
        finally:
            os.close(wait_end)

    def release(self):
        """Give up the directory. The cleaner removes it as soon as no service holds the link either."""
        os.close(self.link)


class SwiftService:
    """Channel to the Swift service.

    Process, connection and loaded index form one session: they are created together and
    discarded together. An exchange that fails in any way discards the whole session, so
    neither a late byte nor abandoned work of the service can reach a later caller. Closing
    only the socket is not enough: the service could still be busy with the abandoned request.

    The service belongs to this server alone: it listens in the server's private directory, and it
    exits when its stdin ends, which only this server holds open. The directory outlives the
    session, so that the next service continues with the index database of the last one.

    `_lock` guards the session: only `send_request` takes it, and the methods it calls run with
    the lock held. `shutdown_now` and `_cleanup` run without it, at shutdown only.
    """
    _instance = None
    _initialized = False

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(SwiftService, cls).__new__(cls)
        return cls._instance

    def __init__(self):
        logger.info("Initialized Swift service object. Not loaded yet.")
        if not SwiftService._initialized:
            self._directory: Optional[ServerDirectory] = None
            self.reader: Optional[asyncio.StreamReader] = None
            self.writer: Optional[asyncio.StreamWriter] = None
            self.swift_process: Optional[subprocess.Popen] = None
            self._lock = asyncio.Lock()
            self._request_ids = itertools.count(1)
            # Last project load_index loaded, with the index store the service found for it. It survives
            # the session, so that a new one can open the same store again
            self._project: Optional[Tuple[str, Optional[str]]] = None
            # Whether the service confirmed `_project` on the current connection
            self._index_loaded = False
            # A signal that arrives while a process is being created is handled right afterwards
            self._spawning = False
            self._pending_signal: Optional[int] = None
            SwiftService._initialized = True
            # Register cleanup on Python process exit
            atexit.register(self._cleanup)

    def _cleanup(self):
        """Cleanup method that runs when Python process exits"""
        logger.info("Running Swift service cleanup on process exit")
        if self.swift_process:
            try:
                # Try to terminate the process group
                os.killpg(os.getpgid(self.swift_process.pid), signal.SIGTERM)
                # Wait a bit for graceful termination
                self.swift_process.wait(timeout=2)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                # If process doesn't exist or doesn't terminate, try force kill
                try:
                    os.killpg(os.getpgid(self.swift_process.pid), signal.SIGKILL)
                except ProcessLookupError:
                    pass
            self.swift_process = None

    def _spawn_process(self) -> subprocess.Popen:
        """Start the Swift MCP service process."""
        # Set the PATH to include the directory containing the Swift executable
        env = os.environ.copy()
        script_dir = os.path.dirname(os.path.abspath(__file__))
        relative_swift_executable_dir = "../../swift-service/.build/debug"
        swift_executable_dir = os.path.abspath(os.path.join(script_dir, relative_swift_executable_dir))
        env["PATH"] = f"{swift_executable_dir}:{env.get('PATH', '')}"
        logger.info(f"Starting Swift service with executable at: {swift_executable_dir}")

        # Neither output of the service may go to a pipe: it would block once nobody reads there, and
        # this server's own stderr belongs to a client that may not. stdout is only debug output.
        with open(log_file, "ab") as log:
            # Start the Swift MCP service with a new process group
            return subprocess.Popen(
                [
                    "./IndexStoreMCPService",
                    self._directory.socket_path,
                    self._directory.database_path,
                ],
                cwd=swift_executable_dir,  # Set the working directory
                env=env,  # Pass the updated environment
                stdin=subprocess.PIPE,  # Never written to: the service exits when it ends
                stdout=subprocess.DEVNULL,
                stderr=log,
                pass_fds=(self._directory.link,),  # Keeps the cleaner waiting while the service runs
                preexec_fn=os.setpgrp  # Create new process group
            )

    def _prepare_directory(self):
        """Provide the private directory, without the socket file of an earlier service."""
        if self._directory is not None and not os.path.isdir(self._directory.path):
            logger.info(f"Directory {self._directory.path} is gone, creating another one")
            self._directory.release()
            self._directory = None
        if self._directory is None:
            self._directory = ServerDirectory()
        try:
            os.unlink(self._directory.socket_path)
        except FileNotFoundError:
            pass

    def _discard_session(self):
        """Drop connection, process and loaded index. Never awaits, so cancellation cannot interrupt it."""
        if self.writer:
            self.writer.transport.abort()
        self.reader = None
        self.writer = None
        self._index_loaded = False

        process = self.swift_process
        if process is None:
            return
        if process.poll() is None:
            logger.info(f"Killing Swift service process {process.pid}")
            try:
                os.killpg(process.pid, signal.SIGKILL)  # the process leads its own group
                process.wait(timeout=2)
            except (ProcessLookupError, PermissionError, subprocess.TimeoutExpired) as e:
                logger.error(f"Killing Swift service process {process.pid}: {e!r}")
        if process.poll() is not None:
            process.stdin.close()
            self.swift_process = None

    def _session_is_usable(self) -> bool:
        return (
            self.swift_process is not None
            and self.swift_process.poll() is None
            and self.reader is not None
            and self.writer is not None
            and not self.writer.is_closing()
            and not self.reader.at_eof()
        )

    async def _ensure_session(self):
        """Keep the current session if it is alive, else start a process and connect to it."""
        if self._session_is_usable():
            return
        self._discard_session()
        if self.swift_process is not None:
            raise ToolError("Failed to start Swift service: the previous process has not exited yet")

        logger.info("Starting Swift service")
        self._spawning = True
        try:
            self._prepare_directory()
            self.swift_process = self._spawn_process()
        finally:
            self._spawning = False
            if self._pending_signal is not None:
                self.shutdown_now(self._pending_signal)
        last_error = "no connection attempt finished"
        try:
            async with asyncio.timeout(START_TIMEOUT_SECONDS):
                while True:
                    if self.swift_process.poll() is not None:
                        raise ToolError(
                            "Failed to start Swift service: the process exited with status "
                            f"{self.swift_process.returncode}")
                    try:
                        self.reader, self.writer = await asyncio.open_unix_connection(
                            self._directory.socket_path, limit=RESPONSE_LIMIT_BYTES)
                        logger.info("Connected to Swift service")
                        return
                    except OSError as e:
                        last_error = str(e)
                    await asyncio.sleep(0.05)
        except TimeoutError:
            raise ToolError(
                f"Failed to connect to Swift service within {START_TIMEOUT_SECONDS} seconds: {last_error}")

    def shutdown_now(self, signum: int):
        """Kill the Swift service and leave the Python process. Called from the signal handler.

        The handler interrupts the main thread at any point, also while it holds `_lock` or a lock
        inside Popen. So this takes no lock, does not wait for the process and uses no asyncio.
        The cleaner removes the directory once both processes are gone.
        """
        if self._spawning:
            # The process may exist already, but its pid is not known yet. _ensure_session calls again.
            self._pending_signal = signum
            return
        try:
            process = self.swift_process
            if process is not None and process.returncode is None:
                try:
                    os.killpg(process.pid, signal.SIGKILL)  # the process leads its own group
                except (ProcessLookupError, PermissionError):
                    pass  # it has already exited
            logger.info(f"Received signal {signum}, Swift service shutdown complete")
        finally:
            os._exit(0)

    async def send_request(self, method: str, params: Dict[str, Any]) -> Dict[str, Any]:
        """Send a request to the Swift service and get the response.

        Returns the answer to exactly this request or raises ToolError. One request at a time;
        further callers wait. A query needs a project that load_index has loaded before.
        """
        try:
            async with self._lock:
                try:
                    if method == LOAD_METHOD:
                        return await self._load(params["projectName"])
                    return await self._query(method, params)
                except SessionIntactError:
                    raise
                except BaseException:  # includes cancellation of the calling task
                    self._discard_session()
                    raise
        except ToolError as e:
            logger.error(str(e))
            raise
        except Exception as e:
            logger.error(f"Swift service error: {str(e)}")
            raise ToolError(f"Swift service error: {str(e)}")

    async def _load(self, project: str, store_path: Optional[str] = None) -> Dict[str, Any]:
        """Load a project's index and remember the project for later sessions. With `store_path`
        exactly this index store is opened, else the service looks for one by the project's name."""
        # Forgotten until the outcome is known: after a timeout nobody can say which index the
        # service holds, so queries must ask for load_index instead of using the earlier project.
        previous, self._project, self._index_loaded = self._project, None, False
        params = {"projectName": project}
        if store_path is not None:
            params["storePath"] = store_path
        try:
            await self._ensure_session()
            result = await self._exchange(LOAD_METHOD, params, LOAD_TIMEOUT_SECONDS)
            if result["value"].get("needsNewProcess"):
                # A service process opens only one store. This one holds another
                self._discard_session()
                await self._ensure_session()
                result = await self._exchange(LOAD_METHOD, params, LOAD_TIMEOUT_SECONDS)
        except SessionIntactError:
            self._project = previous
            raise
        status = result["value"]
        if status["available"]:
            if store_path is not None and status.get("storePath") != store_path:
                raise ToolError("Swift service error: the service opened another index store than requested")
            self._project = (project, status.get("storePath"))
            self._index_loaded = True
        else:
            self._project = previous
        return result

    async def _query(self, method: str, params: Dict[str, Any]) -> Dict[str, Any]:
        """Run a query against the loaded index, loading it again first in a new session."""
        if self._project is None:
            raise SessionIntactError("No index is loaded. Call load_index with the project name first.")
        await self._ensure_session()
        if not self._index_loaded:
            # The service answers queries without an index with an empty result, not an error
            loaded = self._project
            project, store_path = loaded
            if store_path is None:
                # Looking the name up again could find another index than the caller loaded
                raise SessionIntactError(
                    f"The index for project '{project}' is not known exactly after a restart of the "
                    "Swift service, call load_index.")
            try:
                await self._load(project, store_path)
            except SessionIntactError as e:
                raise SessionIntactError(
                    f"The index for project '{project}' could not be loaded again after a restart of the "
                    f"Swift service, call load_index: {e}")
            finally:
                self._project = loaded
            if not self._index_loaded:
                raise SessionIntactError(
                    f"The index for project '{project}' is not available, call load_index.")
        return await self._exchange(method, params, QUERY_TIMEOUT_SECONDS)

    async def _exchange(self, method: str, params: Dict[str, Any], timeout: float) -> Dict[str, Any]:
        """Write one request and read its answer. After any error but SessionIntactError the
        connection is in an unknown state and the caller must discard the session."""
        request_id = str(next(self._request_ids))
        logger.info(f"Sending request to swift service: {method}({params})")
        request = {
            "id": request_id,
            "method": method,
            "params": params
        }
        try:
            async with asyncio.timeout(timeout):
                self.writer.write(json.dumps(request).encode() + b'\n')
                await self.writer.drain()
                line = await self.reader.readuntil(b'\n')
        except TimeoutError:
            raise ToolError(f"Swift service error: no answer to {method} within {timeout} seconds")
        except asyncio.LimitOverrunError:
            raise ToolError(
                f"Swift service error: the answer to {method} is larger than the limit of "
                f"{RESPONSE_LIMIT_BYTES} bytes. Use a narrower query.")
        except asyncio.IncompleteReadError:
            raise ToolError(f"Swift service error: the service closed the connection before it answered {method}")

        try:
            response = json.loads(line)
        except ValueError as e:
            raise ToolError(f"Failed to decode Swift service response: {str(e)}")
        if isinstance(response, dict) and response.get("id") == "" and response.get("error"):
            # The service could not read the id of the line it rejects. It sends one answer per line,
            # and this request is the only one on the connection without an answer.
            raise SessionIntactError(f"Swift service error: {response['error']}")
        if not isinstance(response, dict) or response.get("id") != request_id:
            raise ToolError(f"Swift service error: received an answer that does not belong to this {method} request")

        if response.get("error"):
            raise SessionIntactError(f"Swift service error: {response['error']}")
        result = response["result"]
        if isinstance(result, dict) and "error" in result:
            raise SessionIntactError(f"Swift service error: {result['error']}")
        return result

@mcp.tool()
async def load_index(projectName: str) -> bool:
    """
    Load the IndexStore for a project from the Derived Data folder.
    
    Args:
        projectName: Name of the project to load the index for.
    
    Returns:
        bool: True if the index was loaded successfully, False otherwise.
    """
    logger.info(f"Loading index for project: {projectName}")
    try:
        result = await swift_service.send_request("is_available", {"projectName": projectName})
        logger.error(f"Request sent successfully: {result}")
        return result["value"]["available"]
    except Exception as e:
        logger.error(f"Failed to load index for project '{projectName}': {str(e)}")
        raise ToolError(f"Failed to load index for project '{projectName}': {str(e)}")

@mcp.tool()
async def symbol_occurrences(filePath: str, lineNumber: int) -> Dict[str, Any]:
    """
    Get symbols occurring at a specific location in a file.
    
    Args:
        filePath: Absolute path to the file
        lineNumber: Line number in the file
    
    Returns:
        Dict containing symbol information at the specified location
    """
    try:
        if not isinstance(lineNumber, int) or lineNumber < 1:
            raise ToolError("lineNumber must be a positive integer")

        params = {
            "filePath": str(filePath),
            "lineNumber": str(lineNumber)
        }
        return await swift_service.send_request("symbol_occurrences", params)

    except ToolError:
        raise
    except Exception as e:
        raise ToolError(f"Failed to get symbol occurrences: {str(e)}")

@mcp.tool()
async def get_occurrences(usr: str, roles: List[str]) -> Dict[str, Any]:
    """
    Get all occurrences of a symbol by its USR.
    
    Args:
        usr: The USR (Unified Symbol Resolution) of the symbol
        roles: The roles to search for (must be "reference" or "definition")
    
    Returns:
        Dict containing all occurrences of the symbol
    """
    try:
        valid_roles = ["reference", "definition"]
        invalid_roles = [role for role in roles if role not in valid_roles]
        if invalid_roles:
            raise ToolError(f"Invalid roles: {invalid_roles}. Must be one of: {valid_roles}")

        params = {
            "usr": str(usr),
            "roles": ",".join(roles)
        }
        return await swift_service.send_request("get_occurrences", params)

    except ToolError:
        raise
    except Exception as e:
        raise ToolError(f"Failed to get symbol occurrences: {str(e)}")

@mcp.tool()
async def search_pattern(pattern: str, options: Optional[List[str]] = None) -> Dict[str, Any]:
    """
    Search for symbol occurrences matching a pattern.
    
    Args:
        pattern: The pattern to search for
        options: Optional list of search options. Valid options are:
                - anchorStart: Match pattern at start of symbol name
                - anchorEnd: Match pattern at end of symbol name
                - subsequence: Match pattern as subsequence (not exact match)
                - ignoreCase: Case-insensitive matching
    
    Returns:
        Dict containing matching **canonical** symbol occurrences
    """
    try:
        valid_options = ["anchorStart", "anchorEnd", "subsequence", "ignoreCase"]
        if options:
            invalid_options = [opt for opt in options if opt not in valid_options]
            if invalid_options:
                raise ToolError(f"Invalid options: {invalid_options}. Must be one of: {valid_options}")

        params = {"pattern": str(pattern)}
        if options:
            params["options"] = ",".join(options)
            
        return await swift_service.send_request("search_pattern", params)

    except ToolError:
        raise
    except Exception as e:
        raise ToolError(f"Failed to search pattern: {str(e)}")

def configure_logger(log_file_path):
    """
    Removes all console (StreamHandler) loggers from the root logger,
    and attaches a TimedRotatingFileHandler so all logs go to file only.
    No logs will appear in the terminal.
    """
    # 1) Get the root logger
    root_logger = logging.getLogger()

    # 2) Set the overall logging level (DEBUG, INFO, etc.)
    #    If you want fewer messages in your log file, choose INFO or higher.
    root_logger.setLevel(logging.DEBUG)

    # 3) Remove *all* existing handlers (which usually includes the console)
    while root_logger.handlers:
        root_logger.removeHandler(root_logger.handlers[0])

    # 4) Create a rotating file handler
    #    - Rotates at midnight, keeps 30 backups
    #    - You can also use a plain FileHandler if you prefer
    file_handler = TimedRotatingFileHandler(
        filename=log_file_path,
        when="midnight",
        interval=1,
        backupCount=30,
    )

    # 5) Configure a log format
    formatter = logging.Formatter(
        "%(asctime)s - %(levelname)s - [ThreadId(%(thread)d)] %(filename)s:%(lineno)d: %(message)s"
    )
    file_handler.setFormatter(formatter)

    # 6) Attach the file handler to the root logger
    root_logger.addHandler(file_handler)

    return root_logger

logger = configure_logger(log_file)

logger.info("Logger configured successfully.")

# Create a global instance of SwiftService
swift_service = SwiftService()

# Set up signal handlers for clean shutdown
def handle_shutdown(signum, frame):
    swift_service.shutdown_now(signum)

signal.signal(signal.SIGTERM, handle_shutdown)
signal.signal(signal.SIGINT, handle_shutdown)
