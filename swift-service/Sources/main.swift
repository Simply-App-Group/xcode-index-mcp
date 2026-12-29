import Foundation

// MARK: - Main

// The MCP server starts this process and owns it: it chooses the socket and the database directory, and it
// holds the other end of stdin open for as long as it lives. There is no default address on purpose.
let arguments = CommandLine.arguments
guard arguments.count == 3 else {
    fputs("Usage: IndexStoreMCPService <socket path> <database directory>\n", stderr)
    exit(EX_USAGE)
}

// `_exit`, because other threads may be using the index: `exit` would destroy it under them.
onEndOfInput(of: STDIN_FILENO) { _exit(EXIT_SUCCESS) }

print("Starting IndexStore MCP Server...")
let database = IndexDatabase(directory: URL(fileURLWithPath: arguments[2], isDirectory: true))
let server = TCPServer(socketPath: arguments[1], symbolProvider: RealSymbolProvider(database: database))
server.start()
