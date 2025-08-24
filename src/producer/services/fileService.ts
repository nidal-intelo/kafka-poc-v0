import { Readable } from 'stream';
import { parse } from 'csv-parse'; // Use require for csv-parse
import { v4 as uuidv4 } from 'uuid';
import { sendMessage, sendProgress } from '../../common/kafka';
import { InjectionMessage, FileUploadStatus, SourceDefinition, UploadJob } from '../../common/types';
import { updateUploadJob } from './uploadJobService';
import { Message } from 'kafkajs'; // Import KafkaJS Message type

const INJECTION_TOPIC = 'injection';

// --- Configuration for Chunking ---
const CHUNK_SIZE = parseInt(process.env.PRODUCER_CHUNK_SIZE || '1000', 10); // Number of rows per chunk
const CHUNK_TIMEOUT_MS = parseInt(process.env.PRODUCER_CHUNK_TIMEOUT_MS || '100', 10); // Max time to wait for a chunk to fill

/**
 * Processes an uploaded CSV file stream, parses it row by row,
 * sends each row as an InjectionMessage (JSON) to Kafka, and updates progress.
 * Now implements chunking for efficiency.
 * @param orgId The organization ID.
 * @param sourceDefinition The SourceDefinition object.
 * @param fileName The name of the uploaded file.
 * @param fileStream The readable stream of the file content.
 * @param uploadJob The UploadJob tracking object.
 */
export async function processAndStreamFile(
    orgId: string,
    sourceDefinition: SourceDefinition,
    fileName: string,
    fileStream: Readable,
    uploadJob: UploadJob
): Promise<void> {
    console.log(`[FileService] Starting processing for file: ${fileName} (Job ID: ${uploadJob.jobId}) with chunk size ${CHUNK_SIZE}`);

    let rowCount = 0;
    let headers: string[] = [];
    const parser = fileStream.pipe(parse({
        columns: true,
        skip_empty_lines: true,
        trim: true,
    }));

    // Buffer to hold messages before sending as a chunk
    const messageBuffer: Message[] = []; // Store KafkaJS Message objects directly
    let chunkSendTimeout: NodeJS.Timeout | null = null;

    // Function to send a chunk of messages
    const sendChunk = async () => {
        if (messageBuffer.length === 0) return;

        const currentChunk = [...messageBuffer]; // Copy the buffer
        messageBuffer.length = 0; // Clear the original buffer

        console.log(`[FileService] Sending chunk of ${currentChunk.length} messages for job ${uploadJob.jobId}`);

        try {
            // sendMessage now expects an array of KafkaJS Message objects for batching
            await sendMessage(INJECTION_TOPIC, '', currentChunk); // Key is not used for batch send

            // Send a single progress update for the whole chunk instead of individual row updates
            const firstMsg = JSON.parse(currentChunk[0].value!.toString()) as InjectionMessage;
            await sendProgress(
                firstMsg.id,
                firstMsg.sourceId,
                firstMsg.jobId,
                firstMsg.batchId,
                firstMsg.rowNumber,
                firstMsg.sourceFile,
                FileUploadStatus.INJECTED,
                `Chunk of ${currentChunk.length} rows injected successfully.`
            );
            updateUploadJob(uploadJob.jobId, {
                processedRows: uploadJob.processedRows + currentChunk.length,
                status: FileUploadStatus.INJECTED
            });
        } catch (error) {
            console.error(`[FileService] Failed to send chunk for job ${uploadJob.jobId}:`, error);
            // Send a single failure progress update for the whole chunk
            const firstMsg = JSON.parse(currentChunk[0].value!.toString()) as InjectionMessage;
            await sendProgress(
                firstMsg.id,
                firstMsg.sourceId,
                firstMsg.jobId,
                firstMsg.batchId,
                firstMsg.rowNumber,
                firstMsg.sourceFile,
                FileUploadStatus.FAILED,
                `Failed to inject chunk of ${currentChunk.length} rows: ${error instanceof Error ? error.message : String(error)}`
            );
        }
    };

    for await (const record of parser) {
        rowCount++;

        if (headers.length === 0 && record) {
            headers = Object.keys(record);
            console.log(`[FileService] Fallback: Headers extracted from first record for ${fileName}: ${headers.join(', ')}`);
        }

        const rowData: Record<string, string | number | boolean | null> = {};
        for (const key in record) {
            if (Object.prototype.hasOwnProperty.call(record, key)) {
                rowData[key] = record[key];
            }
        }

        const messageId = uuidv4();
        const injectionMessage: InjectionMessage = {
            id: messageId,
            sourceId: sourceDefinition.id,
            jobId: uploadJob.jobId,
            batchId: uploadJob.batchId,
            rowNumber: rowCount,
            data: rowData,
            headers: headers,
            sourceFile: fileName,
            timestamp: new Date().toISOString(),
        };

        // Add to buffer as a KafkaJS Message object
        messageBuffer.push({
            key: messageId,
            value: JSON.stringify(injectionMessage),
        });

        // If buffer is full, send the chunk
        if (messageBuffer.length >= CHUNK_SIZE) {
            if (chunkSendTimeout) {
                clearTimeout(chunkSendTimeout);
                chunkSendTimeout = null;
            }
            await sendChunk();
        } else if (!chunkSendTimeout) {
            // Start a timeout if buffer is not full but no timeout is active
            chunkSendTimeout = setTimeout(async () => {
                await sendChunk();
                chunkSendTimeout = null;
            }, CHUNK_TIMEOUT_MS);
        }
    }

    // Ensure any remaining messages in the buffer are sent after the loop
    if (chunkSendTimeout) {
        clearTimeout(chunkSendTimeout);
    }
    if (messageBuffer.length > 0) {
        await sendChunk();
    }

    // After all rows processed, update the final job status
    updateUploadJob(uploadJob.jobId, {
        status: FileUploadStatus.COMPLETED,
        totalRows: rowCount,
        processedRows: rowCount,
    });
    console.log(`[FileService] Finished processing file: ${fileName}. Total rows: ${rowCount}`);
}