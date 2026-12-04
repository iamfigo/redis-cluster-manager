# Dependency upgrade implementation plan

> Execute in this chat, using the executing-plans workflow. The user requested upgrading all libraries to the latest stable versions.

**Goal:** Upgrade both runtime dependencies and the Maven plugins used by the build, retaining Java 8 bytecode and the existing command-line tools.

**Architecture:** Migrate Fastjson imports to Fastjson 2, adapt the existing Jedis calls to Jedis 8.1.0, and replace the temporary Jedis 2.9 ACL adapter with the native username/password API. Keep the existing package structure and data formats.

**Constraints:** Only stable releases. No changes to Redis server configuration or version. Redis 6.2.10 is outside Jedis 8's official support matrix, so verify the monitor on that instance and report the limit. Preserve user edits. Do not run migration/write utilities against production during testing.

**Review focus:** Authentication order and failure behavior; scan cursor continuation; pooled connection lifecycle; sorted-set ordering and values; JSON import/export structure and number types.

- [x] Update pom.xml to Fastjson2 2.0.66, Jedis 8.1.0, compiler 3.16.0, assembly 3.8.0, clean 3.5.0, resources 3.5.0, jar 3.5.1, and surefire 3.6.1. Use release 8 and fail on compilation errors. Replace the removed assembly:assembly goal in assembly.sh with assembly:single.
- [x] Compile all main/test sources with the new dependencies, identify and adapt incompatible APIs. Keep import/export semantics and collection ordering.
- [x] Run the existing eight authentication scenarios against the packaged artifact; cover changed JSON round trips and scan/cluster API contracts with local tests where needed. Build using Java 8 and a current JDK.
- [x] Review the complete diff, dependency tree, packaged versions, and Java 8 execution. Sync the verified source changes to the requested project.
- [x] Deploy the upgraded jar through tb to mg14 with backup and checksum checks, then verify the monitor against 6209 and provide sampling findings and compatibility limits.

Version sources: Maven Central metadata, https://github.com/redis/jedis/releases, https://github.com/alibaba/fastjson2/releases, and Apache Maven plugin documentation. Checked 2026-12-04.

Progress: Java 8 and Java 21 builds pass. The Java 21-built artifact passes all 11 Python regression tests on Java 8; all base class files are Java 8 compatible. Runtime dependency tree audited. Independent review in progress.

Ruling: use the user-requested checkout with a temporary build copy rather than create a worktree or commits; source sync checks baseline hashes to preserve concurrent user edits. Keep Java 8 runtime compatibility and do not upgrade the Redis server.

Independent review: fixed the confirmed Jedis 8 eager cluster initialization regression by connecting only in commands that need the shared cluster. The analyze wrapper returns before raw argument echo. Two new packaged-entrypoint tests reproduced failures before the fix; the full suite now includes 13 cases.

Ruling: preexisting sorted-set import score truncation and legacy pooled-connection leaks remain outside this dependency upgrade. Neither is introduced by the migration; document them rather than change production data migration behavior without scoped regression coverage.

Final validation: project build succeeds; all 13 packaged-artifact regression tests pass on Java 8; diff whitespace check passes. Candidate authenticated and sampled mg14 6209 for 5 seconds (869 monitor records), then promoted with backup. No server configuration or Redis data was changed.
