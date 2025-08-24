// src/progress/services/progressService.ts

import { ProgressMessage, ProgressStats, FileUploadStatus, ProgressSummaryResponse } from '../../common/types';

// In-memory store for global and file-specific progress stats
const globalProgressStats: ProgressStats = {
    totalInjected: 0,
    totalArchived: 0,
    totalConverted: 0,
    totalValidated: 0,
    totalValidationFailed: 0,
    totalProcessing: 0,
    totalCompleted: 0,
    totalFailed: 0,
    lastUpdated: new Date().toISOString(),
    files: {}, // File-specific stats will be nested here
};

// Map to store SSE clients for real-time updates
const sseClients: { id: string; res: any }[] = []; // 'res' is an Express Response object

/**
 * Updates the in-memory progress statistics based on a new ProgressMessage.
 * @param message The ProgressMessage received from Kafka.
 */
export function updateProgressStats(message: ProgressMessage): void {
    const { sourceFile, status, jobId, rowNumber } = message;

    // Update global stats
    updateStats(globalProgressStats, status);

    // Update file-specific stats
    if (!globalProgressStats.files[sourceFile]) {
        globalProgressStats.files[sourceFile] = {
            totalInjected: 0,
            totalArchived: 0,
            totalConverted: 0,
            totalValidated: 0,
            totalValidationFailed: 0,
            totalProcessing: 0,
            totalCompleted: 0,
            totalFailed: 0,
            lastUpdated: new Date().toISOString(),
        };
    }
    updateStats(globalProgressStats.files[sourceFile], status);

    console.log(`[ProgressService] Updated stats for ${sourceFile} (Row ${rowNumber}): ${status}`);

    // Notify SSE clients about the update
    notifySseClients();
}

/**
 * Helper function to update a stats object based on a status.
 * @param stats The stats object to update (global or file-specific).
 * @param status The FileUploadStatus from the message.
 */
function updateStats(stats: ProgressStats | {
    totalInjected: number;
    totalArchived: number;
    totalConverted: number;
    totalValidated: number;
    totalValidationFailed: number;
    totalProcessing: number;
    totalCompleted: number;
    totalFailed: number;
    lastUpdated: string;
}, status: FileUploadStatus): void {
    switch (status) {
        case FileUploadStatus.INJECTED:
            stats.totalInjected++;
            break;
        case FileUploadStatus.ARCHIVED:
            stats.totalArchived++;
            break;
        case FileUploadStatus.CONVERTED:
            stats.totalConverted++;
            break;
        case FileUploadStatus.VALIDATED:
            stats.totalValidated++;
            break;
        case FileUploadStatus.VALIDATION_FAILED:
            stats.totalValidationFailed++;
            break;
        case FileUploadStatus.PROCESSING:
            stats.totalProcessing++;
            break;
        case FileUploadStatus.COMPLETED:
            stats.totalCompleted++;
            if (stats.totalProcessing > 0) stats.totalProcessing--;
            break;
        case FileUploadStatus.FAILED:
            stats.totalFailed++;
            if (stats.totalProcessing > 0) stats.totalProcessing--;
            break;
    }
    stats.lastUpdated = new Date().toISOString();
}

/**
 * Calculates and returns the current overall progress summary.
 * @returns ProgressSummaryResponse object.
 */
export function getProgressSummary(): ProgressSummaryResponse {
    const totalFiles = Object.keys(globalProgressStats.files).length;
    const totalRows = globalProgressStats.totalInjected;

    // Validation Progress: (Validated + Failed Validation) / Injected
    const validationProcessed = globalProgressStats.totalValidated + globalProgressStats.totalValidationFailed;
    const validationRate = totalRows > 0 ? (validationProcessed / totalRows) * 100 : 0;

    // Databricks Processing Progress: (Completed + Failed) / Validated (assuming validated rows are sent to Databricks)
    const databricksProcessed = globalProgressStats.totalCompleted + globalProgressStats.totalFailed;
    const databricksTotalEligible = globalProgressStats.totalValidated; // Only validated rows go to Databricks
    const databricksCompletionRate = databricksTotalEligible > 0 ? (databricksProcessed / databricksTotalEligible) * 100 : 0;


    // Ensure rates are not NaN if denominators are zero
    const finalValidationRate = isNaN(validationRate) ? 0 : validationRate;
    const finalDatabricksCompletionRate = isNaN(databricksCompletionRate) ? 0 : databricksCompletionRate;


    return {
        global: { ...globalProgressStats, files: {} },
        files: globalProgressStats.files,
        summary: {
            totalFiles,
            totalRows,
            // For the frontend, we'll expose two distinct rates
            successRate: parseFloat(finalValidationRate.toFixed(2)), // Renaming for clarity in frontend
            completionRate: parseFloat(finalDatabricksCompletionRate.toFixed(2)), // Renaming for clarity in frontend
        }
    };
}

/**
 * Resets all progress statistics.
 */
export function resetProgressStats(): void {
    globalProgressStats.totalInjected = 0;
    globalProgressStats.totalArchived = 0;
    globalProgressStats.totalConverted = 0;
    globalProgressStats.totalValidated = 0;
    globalProgressStats.totalValidationFailed = 0;
    globalProgressStats.totalProcessing = 0;
    globalProgressStats.totalCompleted = 0;
    globalProgressStats.totalFailed = 0;
    globalProgressStats.lastUpdated = new Date().toISOString();
    globalProgressStats.files = {};
    console.log("[ProgressService] All progress statistics reset.");
    notifySseClients(); // Notify clients about reset
}

/**
 * Adds a new SSE client to the list.
 * @param clientId Unique ID for the client.
 * @param res Express Response object for sending events.
 */
export function addSseClient(clientId: string, res: any): void {
    sseClients.push({ id: clientId, res });
    console.log(`[ProgressService] SSE client added: ${clientId}. Total clients: ${sseClients.length}`);
    // Immediately send current state to new client
    res.write(`data: ${JSON.stringify(getProgressSummary())}\n\n`);
}

/**
 * Removes an SSE client from the list.
 * @param clientId Unique ID of the client to remove.
 */
export function removeSseClient(clientId: string): void {
    const index = sseClients.findIndex(client => client.id === clientId);
    if (index !== -1) {
        sseClients.splice(index, 1);
        console.log(`[ProgressService] SSE client removed: ${clientId}. Total clients: ${sseClients.length}`);
    }
}

/**
 * Notifies all connected SSE clients with the latest progress summary.
 */
function notifySseClients(): void {
    const data = JSON.stringify(getProgressSummary());
    sseClients.forEach(client => {
        try {
            client.res.write(`data: ${data}\n\n`);
        } catch (error) {
            console.error(`[ProgressService] Error sending SSE to client ${client.id}:`, error);
            // Remove client if sending fails
            removeSseClient(client.id);
        }
    });
}