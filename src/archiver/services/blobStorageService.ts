// src/archiver/services/blobStorageService.ts

import * as fs from 'fs';
import * as path from 'path';

const BLOB_STORAGE_DIR = path.join(__dirname, '..', '..', '..', 'blob_storage'); // e.g., project_root/blob_storage

// Ensure the directory exists
if (!fs.existsSync(BLOB_STORAGE_DIR)) {
    fs.mkdirSync(BLOB_STORAGE_DIR, { recursive: true });
    console.log(`[BlobStorageService] Created local blob storage directory: ${BLOB_STORAGE_DIR}`);
}

/**
 * Saves data to a simulated blob storage location.
 * @param filePath The relative path within the blob storage (e.g., 'orgId/sourceId/jobId/rowId.json').
 * @param data The data to save (e.g., JSON string).
 * @returns A Promise that resolves when the data is saved.
 */
export async function saveToBlob(filePath: string, data: string): Promise<void> {
    const fullPath = path.join(BLOB_STORAGE_DIR, filePath);
    const dir = path.dirname(fullPath);

    // Ensure the directory structure exists
    await fs.promises.mkdir(dir, { recursive: true });

    // Write the data to the file
    await fs.promises.writeFile(fullPath, data, 'utf8');
    // console.log(`[BlobStorageService] Saved to: ${fullPath}`); // Too verbose for many rows
}

/**
 * Clears all data from the simulated blob storage. For testing/cleanup.
 */
export async function clearBlobStorage(): Promise<void> {
    if (fs.existsSync(BLOB_STORAGE_DIR)) {
        await fs.promises.rm(BLOB_STORAGE_DIR, { recursive: true, force: true });
        await fs.promises.mkdir(BLOB_STORAGE_DIR, { recursive: true });
        console.log("[BlobStorageService] Cleared local blob storage.");
    }
}