import 'dotenv/config'; // Load environment variables from .env file
import express from 'express';
import multer from 'multer'; // For handling multipart/form-data
import cors from 'cors';
import { v4 as uuidv4 } from 'uuid'; // For generating dummy IDs
import { initializeUploadJob, getUploadJob, clearAllUploadJobs, updateUploadJob, getAllUploadJobs } from './services/uploadJobService'; // In-memory job service
import { processAndStreamFile } from './services/fileService';
import { SourceDefinition, SourceType, ZodSourceSchema, FileUploadStatus } from '../common/types';
import { Readable } from 'stream';

const app = express();
const port = process.env.PRODUCER_PORT || 8080;

// Configure Multer for in-memory storage, as we'll stream directly
const upload = multer({ storage: multer.memoryStorage() });

// Middleware
app.use(cors()); // Enable CORS for frontend interaction
app.use(express.json()); // For parsing application/json

// --- DUMMY DATA FOR POC ---
// In a real system, these would be fetched from your context-provider service
const DUMMY_ORG_ID = 'e11d0a2f-1e7a-4c22-b8b8-3f3c4c5e6d7a'; // Example UUID
const DUMMY_SOURCE_DEF: SourceDefinition = {
    orgId: DUMMY_ORG_ID,
    id: 'a1b2c3d4-e5f6-7890-1234-567890abcdef', // Use this as the sourceId from frontend
    label: 'Employee Data Upload',
    fileType: 'csv',
    schema: { // A simple schema for validation in Validator service
        type: 'object',
        properties: {
            id: { type: 'string', required: true, nullable: false, description: 'Employee ID' },
            name: { type: 'string', required: true, nullable: false, description: 'Employee Name', validation: { minLength: 1 } },
            email: { type: 'string', required: true, nullable: false, description: 'Employee Email', validation: { pattern: '^[\\w-\\.]+@([\\w-]+\\.)+[\\w-]{2,4}$' } },
            age: { type: 'integer', required: true, nullable: false, description: 'Employee Age', validation: { min: 18, max: 99 } },
            department: { type: 'string', required: true, nullable: false, description: 'Department' },
            salary: { type: 'number', required: true, nullable: false, description: 'Salary', validation: { min: 0 } },
            hire_date: { type: 'string', required: true, nullable: false, description: 'Hire Date' },
            status: { type: 'string', required: true, nullable: false, description: 'Employment Status' },
        },
    },
    uniqueCols: ['id'],
    orderCols: ['id'],
    createdDate: new Date().toISOString(),
    updatedDate: new Date().toISOString(),
};
// --- END DUMMY DATA ---

// --- Routes ---

// Health check endpoint
app.get('/health', (req, res) => {
    res.status(200).send('Producer service is healthy');
});

// Upload endpoint
// The 'file' in upload.single('file') must match the field name in your Postman form-data
app.post('/org/:orgId/file/upload', upload.single('file'), async (req, res) => {
    const { orgId } = req.params;
    const sourceId = req.query.sourceId as string; // Expect sourceId as a query parameter

    // 1. Basic input validation
    if (!req.file) {
        return res.status(400).send('No file uploaded.');
    }
    if (!sourceId) {
        return res.status(400).send('Source ID is required as a query parameter (e.g., ?sourceId=...)');
    }
    if (orgId !== DUMMY_ORG_ID) {
        console.warn(`[Producer] Unauthorized access attempt for orgId: ${orgId}`);
        return res.status(403).send('Unauthorized organization ID.');
    }
    if (sourceId !== DUMMY_SOURCE_DEF.id) {
        console.warn(`[Producer] Invalid sourceId: ${sourceId}`);
        return res.status(404).send('Source Definition not found for provided ID.');
    }

    const file = req.file;
    const fileName = file.originalname;

    console.log(`[Producer] Received upload: ${fileName} for sourceId: ${sourceId}, orgId: ${orgId}`);

    // In a real system, you would fetch sourceDefinition from a DB/service using sourceId
    // For this POC, we'll use our DUMMY_SOURCE_DEF
    const sourceDefinition = DUMMY_SOURCE_DEF;

    // Validate file type (from source definition)
    if (file.mimetype !== `text/${sourceDefinition.fileType}`) {
        console.error(`[Producer] Invalid file type: ${file.mimetype}. Expected text/${sourceDefinition.fileType}`);
        return res.status(400).send(`Invalid file type. Expected ${sourceDefinition.fileType}.`);
    }

    // 2. Initialize Upload Job (in-memory)
    const uploadJob = initializeUploadJob(orgId, sourceId, fileName);
    if (!uploadJob) {
        return res.status(500).send('Failed to initialize upload job.');
    }

    try {
        // Update job status to PROCESSING right before starting stream processing
        updateUploadJob(uploadJob.jobId, { status: FileUploadStatus.PROCESSING });

        // Convert buffer to Readable stream
        const fileStream = Readable.from(file.buffer);

        // 3. Process and stream file to Kafka
        // This function will handle sending InjectionMessages to Kafka
        await processAndStreamFile(orgId, sourceDefinition, fileName, fileStream, uploadJob);

        // Final update to the job status will happen inside processAndStreamFile,
        // but we might want to check here if it completed as expected
        const finalJobStatus = getUploadJob(uploadJob.jobId);
        if (finalJobStatus?.status !== FileUploadStatus.COMPLETED) {
            console.warn(`[Producer] File processing for job ${uploadJob.jobId} completed with status: ${finalJobStatus?.status}`);
            return res.status(202).json({
                message: 'File processing started, but may have encountered issues. Check progress service.',
                jobId: uploadJob.jobId,
                fileName: fileName,
            });
        }

        res.status(200).json({
            message: 'File uploaded and processing initiated successfully.',
            jobId: uploadJob.jobId,
            fileName: fileName,
        });

    } catch (error) {
        console.error(`[Producer] Error during file upload processing for ${fileName}:`, error);
        // Update job status to FAILED in case of a critical error
        updateUploadJob(uploadJob.jobId, { status: FileUploadStatus.FAILED, processedRows: uploadJob.processedRows, successfulRows: uploadJob.successfulRows, failedRows: uploadJob.failedRows });
        res.status(500).send('Internal server error during file processing.');
    }
});

// Endpoint to get all current upload jobs (for debugging/admin)
app.get('/jobs', (req, res) => {
    res.json(getAllUploadJobs());
});

// Endpoint to clear all in-memory jobs (for testing/cleanup)
app.post('/jobs/clear', (req, res) => {
    clearAllUploadJobs();
    res.status(200).send('All in-memory upload jobs cleared.');
});

// Start the server
app.listen(port, () => {
    console.log(`Producer service running on http://localhost:${port}`);
    console.log(`Access Kafka UI at http://localhost:8090`);
});