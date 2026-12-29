import Foundation
import IndexStoreDB

/// Converts IndexReader responses into wire-serializable formats for TCP communication.
/// This layer acts as an adapter between the IndexReader's native types and the network-serializable types.
protocol SymbolProvider {
    /// Checks if the index service is available for the given project.
    /// - Parameter projectName: The name of the project to check availability for
    /// - Returns: A ServiceStatus object indicating if the service is available and any error messages
    func isAvailable(projectName: String) -> ServiceStatus
    
    /// Retrieves all symbol occurrences at a specific location in a file.
    /// Converts IndexReader's SymbolOccurrence to wire-serializable CodableSymbol.
    /// - Parameters:
    ///   - filePath: The path to the file to search in
    ///   - lineNumber: The line number to search at
    /// - Returns: A SymbolOccurrences object containing the serializable symbols and location information
    func symbolOccurrences(filePath: String, lineNumber: Int) -> SymbolOccurrences
    
    /// Retrieves all occurrences of a symbol with a specific USR and roles.
    /// Converts IndexReader's SymbolOccurrence to wire-serializable CodableOccurrence.
    /// - Parameters:
    ///   - usr: The USR identifier of the symbol to search for
    ///   - roles: Array of role strings to filter occurrences by (e.g., "reference", "definition")
    /// - Returns: An OccurrenceResults object containing the serializable occurrences and search parameters
    func getOccurrences(usr: String, roles: [String]) -> OccurrenceResults
    
    /// Finds canonical symbol occurrences matching a pattern with various search options.
    /// Converts IndexReader's SymbolOccurrence to wire-serializable CodableOccurrence.
    /// - Parameters:
    ///   - pattern: The pattern to match against symbol names
    ///   - options: Array of search option strings (e.g., "anchorStart", "ignoreCase")
    /// - Returns: A PatternSearchResults object containing the serializable occurrences and search parameters
    func findCanonicalOccurrences(pattern: String, options: [String]) -> PatternSearchResults
} 

/// The index database directory of one MCP server. It outlives the service process, which the server may
/// kill at any moment, so that the next process continues with the database instead of building it again.
/// Only one process may use it at a time; the server guarantees that.
struct IndexDatabase {
    let directory: URL

    /// Returns the path at which to open the database of the index store at `storePath`.
    /// Deletes every other database, so there is never more than one.
    func prepare(storePath: String) throws -> String {
        let fileManager = FileManager.default
        // A store that cannot be identified gets a database that no later process takes for its own.
        let name = Self.fingerprint(ofStore: storePath) ?? "process-\(getpid())"
        let database = directory.appendingPathComponent(name, isDirectory: true)
        try fileManager.createDirectory(at: directory, withIntermediateDirectories: true)
        for other in Self.contents(of: directory) where other.lastPathComponent != name {
            try? fileManager.removeItem(at: other)
        }
        if fileManager.fileExists(atPath: database.path) && !Self.recover(database) {
            try fileManager.removeItem(at: database)
        }
        return database.path
    }

    /// Changes whenever a unit file of the store is added, replaced or removed, and is nil without unit files.
    ///
    /// A database may only be used again for the same units: IndexStoreDB adds new and changed units when it
    /// opens one, but does not notice units that disappeared in the meantime and would keep reporting them.
    static func fingerprint(ofStore storePath: String) -> String? {
        let parts = contents(of: URL(fileURLWithPath: storePath, isDirectory: true))
            .sorted { $0.path < $1.path }
            .compactMap { version -> String? in
                var info = stat()
                guard stat(version.appendingPathComponent("units").path, &info) == 0 else { return nil }
                let changed = info.st_mtimespec
                return "\(version.lastPathComponent)-\(info.st_dev)-\(info.st_ino)-\(changed.tv_sec).\(changed.tv_nsec)"
            }
        return parts.isEmpty ? nil : parts.joined(separator: "_")
    }

    /// Puts the database of a killed process where IndexStoreDB looks for an existing one. False if there is
    /// no database or more than one.
    ///
    /// IndexStoreDB works on `v*/p<pid>-*` and moves it to `v*/saved` only when it closes it. What a killed
    /// process leaves is complete up to its last transaction, and a unit is one transaction with all its
    /// symbols. Units that are missing are added when the database is opened.
    private static func recover(_ database: URL) -> Bool {
        let candidates = contents(of: database).flatMap(contents).filter {
            FileManager.default.fileExists(atPath: $0.appendingPathComponent("data.mdb").path)
        }
        guard candidates.count == 1 else { return false }
        let saved = candidates[0].deletingLastPathComponent().appendingPathComponent("saved")
        return rename(candidates[0].path, saved.path) == 0
    }

    private static func contents(of directory: URL) -> [URL] {
        (try? FileManager.default.contentsOfDirectory(at: directory, includingPropertiesForKeys: nil)) ?? []
    }
}

class RealSymbolProvider: SymbolProvider {
    private let database: IndexDatabase
    private var reader: IndexReader?
    static var libIndexStore: String {
        XcodePath.installPath
            .appendingPathComponent("Contents/Developer/Toolchains/XcodeDefault.xctoolchain/usr/lib/libIndexStore.dylib")
            .path
    }
    private let homeRelativeDerivedDataPath = "/Library/Developer/Xcode/DerivedData"
    
    init(database: IndexDatabase, indexReader: IndexReader? = nil) {
        self.database = database
        self.reader = indexReader
    }
    
    private func findStorePath(projectName: String) -> String? {
        let fileManager = FileManager.default
        let derivedDataURL = fileManager.homeDirectoryForCurrentUser.appendingPathComponent(homeRelativeDerivedDataPath)
        print(derivedDataURL)
        guard let contents = try? fileManager.contentsOfDirectory(at: derivedDataURL, includingPropertiesForKeys: nil) else {
            return nil
        }
        return contents
            .filter { $0.lastPathComponent.contains(projectName) }
            .map { $0.appendingPathComponent("Index.noindex/DataStore").path }
            .first
    }
    
    func isAvailable(projectName: String) -> ServiceStatus {
        if reader == nil || reader?.projectName != projectName {
            guard let storePath = findStorePath(projectName: projectName) else {
                print("Store path not found")
                return ServiceStatus(available: false, error: "Store path not found for project: \(projectName)")
            }
            
            do {
                // Closes the previous project's database, which `prepare` deletes. If this load fails, the
                // server asks for the previous project again before its next query.
                reader = nil
                let databasePath = try database.prepare(storePath: storePath)
                print(RealSymbolProvider.libIndexStore)
                let library = try IndexStoreLibrary(dylibPath: RealSymbolProvider.libIndexStore)
                let indexStore = try IndexStoreDB(
                    storePath: storePath,
                    databasePath: databasePath,
                    library: library
                )
                print("Initializing index reader")
                reader = RealIndexReader(
                    indexStore: indexStore, 
                    projectName: projectName
                )
                print("Done initializing index reader")
            } catch let error {
                print("Failed to initialize index reader: \(error)")
                return ServiceStatus(available: false, error: "Failed to initialize index reader: \(error)")
            }
        }
        
        guard let reader = reader else {
            return ServiceStatus(available: false, error: "Index reader is nil after initialization")
        }
        
        let status: ReaderStatus = reader.isAvailable()
        
        switch status {
        case .available:
            return ServiceStatus(available: true, error: nil)
        case .loading:
            return ServiceStatus(available: false, error: "Index is still loading")
        case .unavailable:
            return ServiceStatus(available: false, error: "Index is unavailable")
        }
    }
    
    func symbolOccurrences(filePath: String, lineNumber: Int) -> SymbolOccurrences {
        print("Receved request for symbol occurrences for \(filePath):\(lineNumber)")
        guard let reader = reader else {
            return SymbolOccurrences(symbols: [], location: "\(filePath):\(lineNumber)")
        }
        do {
            let occurrences = try reader.symbolOccurrences(inFilePath: filePath, lineNumber: lineNumber)
            print("==== occurrences ====\n\(occurrences)")
            let symbols = occurrences.map { CodableSymbol(from: $0.symbol) }
            print("==== symbols =====\n\(symbols)")
            return SymbolOccurrences(
                symbols: symbols,
                location: "\(filePath):\(lineNumber)"
            )
        } catch {
            print("Error getting symbol occurrences: \(error)")
            return SymbolOccurrences(
                symbols: [],
                location: "\(filePath):\(lineNumber)",
                error: error.localizedDescription
            )
        }
    }
    
    func getOccurrences(usr: String, roles: [String]) -> OccurrenceResults {
        guard let reader = reader else {
            return OccurrenceResults(occurrences: [], usr: usr, roles: roles)
        }
        let symbolRoles = roles.reduce(into: SymbolRole()) { result, role in
            switch role {
                case "reference":
                    result.insert(.reference)
                case "definition":
                    result.insert(.definition)
                case "declaration":
                    result.insert(.declaration)
                case "read":
                    result.insert(.read)
                case "write":
                    result.insert(.write)
                case "call":
                    result.insert(.call)
                case "dynamic":
                    result.insert(.dynamic)
                case "addressOf":
                    result.insert(.addressOf)
                default:
                    break
            }
        }
        
        let occurrences = reader.occurrences(ofUSR: usr, roles: symbolRoles)
        let codableOccurrences = occurrences.map { CodableOccurrence(from: $0) }
        
        return OccurrenceResults(
            occurrences: codableOccurrences,
            usr: usr,
            roles: roles
        )
    }

    func findCanonicalOccurrences(pattern: String, options: [String]) -> PatternSearchResults {
        guard let reader = reader else {
            return PatternSearchResults(occurrences: [], pattern: pattern, searchOptions: options)
        }

        let anchorStart = options.contains("anchorStart")
        let anchorEnd = options.contains("anchorEnd")
        let subsequence = options.contains("subsequence")
        let ignoreCase = options.contains("ignoreCase")

        let occurrences = reader.findCanonicalOccurrences(
            matching: pattern,
            anchorStart: anchorStart,
            anchorEnd: anchorEnd,
            subsequence: subsequence,
            ignoreCase: ignoreCase
        )

        let codableOccurrences = occurrences.map { CodableOccurrence(from: $0) }

        return PatternSearchResults(
            occurrences: codableOccurrences,
            pattern: pattern,
            searchOptions: options
        )
    }
}