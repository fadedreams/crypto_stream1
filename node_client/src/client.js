
import grpc from 'grpc';
import protoLoader from '@grpc/proto-loader';

// Load the protobuf
const PROTO_PATH = './proto/crypto.proto';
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

