import path from 'path';
import { fileURLToPath } from 'url';
import grpc from 'grpc';
import protoLoader from '@grpc/proto-loader';

// Get the directory name of the current module
const __dirname = path.dirname(fileURLToPath(import.meta.url));

// Construct the path to the proto file
const PROTO_PATH = path.join(__dirname, 'proto', 'crypto.proto');

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
    keepCase: true,
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
});
const cryptoProto = grpc.loadPackageDefinition(packageDefinition).crypto;

// Create a gRPC client
const client = new cryptoProto.CryptoStream('localhost:50051', grpc.credentials.createInsecure());
// const client = new cryptoProto.CryptoStream('go_server:50051', grpc.credentials.createInsecure());

// Function to stream quotes
const streamQuotes = () => {
    const call = client.StreamQuotes({});

    call.on('data', (quote) => {
        console.log('Received quote:', quote);
    });

    call.on('end', () => {
        console.log('Stream ended.');
    });

    call.on('error', (err) => {
        console.error('Error:', err);
    });
};

// Start streaming quotes
streamQuotes();
