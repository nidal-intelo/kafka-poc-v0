import { z } from 'zod'; // We'll use Zod for runtime validation later

// --- Enums ---
export enum FileUploadStatus {
    CREATED = 'CREATED',
    INJECTED = 'INJECTED',
    ARCHIVED = 'ARCHIVED', // New status for Archiver
    CONVERTED = 'CONVERTED', // New status for Archiver
    VALIDATED = 'VALIDATED',
    VALIDATION_FAILED = 'VALIDATION_FAILED',
    PROCESSING = 'PROCESSING',
    COMPLETED = 'COMPLETED',
    FAILED = 'FAILED',
    PARTIALLY_COMPLETED = 'PARTIALLY_COMPLETED',
}

export enum SourceType {
    FILE_UPLOAD = 'FILE_UPLOAD',
    INTEGRATION = 'INTEGRATION',
    // ... other types
}

// --- Source Schema (used in SourceDefinition) ---
export const ZodSourceSchemaProperty = z.object({
    type: z.enum(['string', 'integer', 'number', 'boolean']),
    required: z.boolean(),
    nullable: z.boolean(),
    description: z.string().optional(),
    validation: z.record(z.string(), z.any()).optional(), // Flexible validation rules
}).strip(); // Use strip to remove unknown keys

export const ZodSourceSchema = z.object({
    type: z.literal('object'),
    properties: z.record(z.string(), ZodSourceSchemaProperty),
}).strip();

export type SourceSchema = z.infer<typeof ZodSourceSchema>;


// --- Main Data Models ---

// Source Table (for tracking overall upload job status)
export interface UploadJob {
    orgId: string;
    sourceId: string; // The ID of the source definition
    jobId: string; // Unique ID for this specific upload job/batch
    batchId: string; // Unique ID for the batch (could be same as jobId for single-file uploads)
    type: SourceType;
    status: FileUploadStatus;
    fileName: string; // Name of the uploaded file
    totalRows: number; // Total rows detected in the file
    processedRows: number; // How many rows have been processed (injected, validated, etc.)
    successfulRows: number;
    failedRows: number;
    sourceUpdatedDate: string; // ISO string
    createdDate: string; // ISO string
    updatedDate: string; // ISO string
}

// SourceDefinition Table (configuration for a source)
export interface SourceDefinition {
    orgId: string;
    id: string; // This is the sourceId passed by the frontend
    label: string;
    fileType: 'csv' | 'json' | 'xml' | 'excel' | 'pdf' | 'txt' | 'other';
    schema: SourceSchema; // Our Zod schema for row validation
    uniqueCols: string[]; // Columns for unique identification
    orderCols: string[]; // Columns for ordering
    createdDate: string; // ISO string
    updatedDate: string; // ISO string
}

// --- Kafka Message Payloads ---

// Message sent from Producer to Injection topic
export interface InjectionMessage {
    id: string; // Unique ID for this message (row)
    sourceId: string; // The ID of the SourceDefinition used for this upload
    jobId: string; // ID of the overall upload job
    batchId: string; // ID of the batch (could be same as jobId or fileId)
    rowNumber: number; // 1-based index of the row in the original file
    data: Record<string, string | number | boolean | null>; // Key-value pairs of row data (header:value)
    headers: string[]; // Original headers of the CSV
    sourceFile: string; // Name of the original uploaded file
    timestamp: string; // ISO string
}

// Message sent from Validator to valid_row topic
export interface ValidatedMessage {
    id: string; // Unique ID for this validated message
    originalId: string; // ID of the original InjectionMessage
    sourceId: string;
    jobId: string;
    batchId: string;
    rowNumber: number;
    data: Record<string, string | number | boolean | null>;
    headers: string[];
    sourceFile: string;
    validatedAt: string; // ISO string
}

// Message sent from Validator to invalid_row topic
export interface InvalidMessage {
    id: string; // Unique ID for this invalid message
    originalId: string; // ID of the original InjectionMessage
    sourceId: string;
    jobId: string;
    batchId: string;
    rowNumber: number;
    data: Record<string, string | number | boolean | null>; // Original row data
    headers: string[];
    sourceFile: string;
    error: string; // Detailed error message
    validatedAt: string; // ISO string
}

// Message sent by all services to the progress topic
export interface ProgressMessage {
    id: string; // Unique ID for this progress update
    originalMessageId: string; // ID of the message this progress relates to (InjectionMessage.id)
    sourceId: string; // ID of the source definition
    jobId: string; // ID of the overall upload job
    batchId: string; // ID of the batch
    rowNumber: number;
    sourceFile: string;
    status: FileUploadStatus;
    message?: string; // Optional detailed message
    timestamp: string; // ISO string
}

// Progress statistics for the Progress Service to maintain
export interface ProgressStats {
    totalInjected: number;
    totalArchived: number; // New stat
    totalConverted: number; // New stat
    totalValidated: number;
    totalValidationFailed: number;
    totalProcessing: number;
    totalCompleted: number;
    totalFailed: number;
    lastUpdated: string; // ISO string
    files: {
        [fileName: string]: {
            totalInjected: number;
            totalArchived: number; // New stat
            totalConverted: number; // New stat
            totalValidated: number;
            totalValidationFailed: number;
            totalProcessing: number;
            totalCompleted: number;
            totalFailed: number;
            lastUpdated: string;
        }
    },
}

// For the frontend to get overall summary from Progress Service
export interface ProgressSummaryResponse {
    global: ProgressStats;
    files: { [fileName: string]: any }; // Detailed stats per file
    summary: {
        totalFiles: number;
        totalRows: number;
        successRate: number;
        completionRate: number;
    }
}
