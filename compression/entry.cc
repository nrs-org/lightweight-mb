// Small sqlite_zstd_vfs entry point using the host's SQLite API.
#include <sqlite3ext.h>
SQLITE_EXTENSION_INIT1
#include "zstd_vfs.h"

extern "C" int sqlite3_lmbzstd_init(sqlite3 *, char **, const sqlite3_api_routines *api) {
    SQLITE_EXTENSION_INIT2(api);
    int rc = (new ZstdVFS())->Register("lmb_zstd");
    // The VFS registration must survive the temporary loader connection.
    return rc == SQLITE_OK ? SQLITE_OK_LOAD_PERMANENTLY : rc;
}
