/** Owner-authenticated Fetch and bounded sourceWorkspace/appendUpload RPC share
 * the same durable source upload owner. Neither retries unconfirmed writes. */
export const SOURCE_UPLOAD_CHUNK_PATH = '/api/hhpi/workspace/uploadChunk';
export const SOURCE_UPLOAD_CHUNK_BYTES = 256 * 1024;
/** Owner-authenticated streaming binary download route (avoids Base64 JSON overhead). */
export const SOURCE_DOWNLOAD_PATH = '/api/hhpi/workspace/download';
