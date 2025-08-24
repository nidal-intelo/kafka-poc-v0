import { v4 as uuidv4 } from 'uuid';
import { UploadJob, FileUploadStatus, SourceType } from '../../common/types';

// In-memory store for upload jobs
const uploadJobs = new Map<string, UploadJob>();

/**
 * Initializes a new upload job and stores its initial status.
 * @param orgId The organization ID.
 * @param sourceId The source definition ID.
 * @param fileName The name of the uploaded file.
 * @returns The newly created UploadJob object.
 */
export function initializeUploadJob(
    orgId: string,
    sourceId: string,
    fileName: string,
    totalRows: number = 0 // Will be updated as rows are read
): UploadJob {
    const now = new Date().toISOString();
    const jobId = uuidv4(); // Unique ID for this specific upload run
    const batchId = jobId; // For simplicity, batchId is same as jobId for now

    const newJob: UploadJob = {
        orgId,
        sourceId,
        jobId,
        batchId,
        type: SourceType.FILE_UPLOAD, // Assuming file upload type
        status: FileUploadStatus.CREATED,
        fileName,
        totalRows,
        processedRows: 0,
        successfulRows: 0,
        failedRows: 0,
        sourceUpdatedDate: now,
        createdDate: now,
        updatedDate: now,
    };

    uploadJobs.set(jobId, newJob);
    console.log(`[UploadJobService] New upload job initialized: ${jobId} for file ${fileName}`);
    return newJob;
}

/**
 * Updates an existing upload job's status and progress.
 * @param jobId The ID of the upload job to update.
 * @param updates Partial updates for the UploadJob.
 * @returns The updated UploadJob or undefined if not found.
 */
export function updateUploadJob(jobId: string, updates: Partial<UploadJob>): UploadJob | undefined {
    const job = uploadJobs.get(jobId);
    if (job) {
        const updatedJob = {
            ...job,
            ...updates,
            updatedDate: new Date().toISOString(),
        };
        uploadJobs.set(jobId, updatedJob);
        console.log(`[UploadJobService] Job ${jobId} updated. Status: ${updatedJob.status}, Processed: ${updatedJob.processedRows}/${updatedJob.totalRows}`);
        return updatedJob;
    }
    console.warn(`[UploadJobService] Attempted to update non-existent job: ${jobId}`);
    return undefined;
}

/**
 * Retrieves an upload job by its ID.
 * @param jobId The ID of the upload job.
 * @returns The UploadJob object or undefined if not found.
 */
export function getUploadJob(jobId: string): UploadJob | undefined {
    return uploadJobs.get(jobId);
}

/**
 * Clears all in-memory upload jobs. For testing/cleanup.
 */
export function clearAllUploadJobs(): void {
    uploadJobs.clear();
    console.log("[UploadJobService] All in-memory upload jobs cleared.");
}

// Example: Function to get all current jobs (for potential debug/admin endpoint)
export function getAllUploadJobs(): UploadJob[] {
    return Array.from(uploadJobs.values());
}