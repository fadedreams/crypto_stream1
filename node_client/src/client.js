import path from 'path';
import { fileURLToPath } from 'url';
import grpc from 'grpc';
import protoLoader from '@grpc/proto-loader';
import { InfluxDB, Point } from '@influxdata/influxdb-client';
import promClient from 'prom-client';
import http from 'http';
import dotenv from 'dotenv';

// Load environment variables from .env file
dotenv.config();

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
const client = new cryptoProto.CryptoStream(process.env.GRPC_TARGET, grpc.credentials.createInsecure());

// InfluxDB configuration
const influxDB = new InfluxDB({
    url: process.env.INFLUXDB_URL,
    token: process.env.INFLUXDB_TOKEN
});
const writeApi = influxDB.getWriteApi(process.env.INFLUXDB_ORG, process.env.INFLUXDB_BUCKET);

// Prometheus configuration
const register = new promClient.Registry();
promClient.collectDefaultMetrics({ register });

const quoteReceivedCounter = new promClient.Counter({
    name: 'quotes_received_total',
    help: 'Total number of quotes received',
    labelNames: ['symbol'],
    registers: [register]
});

const acknowledgmentCounter = new promClient.Counter({
    name: 'acknowledgments_sent_total',
    help: 'Total number of acknowledgments sent',
    labelNames: ['symbol'],
    registers: [register]
});

const quoteProcessingDuration = new promClient.Histogram({
    name: 'quote_processing_duration_seconds',
    help: 'Duration of quote processing in seconds',
    labelNames: ['symbol'],
    buckets: promClient.linearBuckets(0, 0.1, 10),
    registers: [register]
});

// Function to stream quotes
const streamQuotes = () => {
    const call = client.StreamQuotes({});

    call.on('data', (quote) => {
        console.log('Received quote:', quote);

        const startTime = process.hrtime();

        // Increment the quote received counter
        quoteReceivedCounter.inc({ symbol: quote.symbol_id });

        // Convert price to number and check for validity
        const askPrice = parseFloat(quote.ask_price);
        const bidPrice = parseFloat(quote.bid_price);

        if (isNaN(askPrice) || isNaN(bidPrice)) {
            console.error('Invalid price data received:', quote);
            return;
        }

        // Write data to InfluxDB
        const point = new Point('crypto_quote')
            .tag('symbolId', quote.symbol_id)
            .floatField('ask_price', askPrice)
            .floatField('ask_size', parseFloat(quote.ask_size))
            .floatField('bid_price', bidPrice)
            .floatField('bid_size', parseFloat(quote.bid_size))
            .timestamp(new Date(quote.time_coinapi));

        writeApi.writePoint(point);

        // Acknowledge the quote
        client.AcknowledgeQuote({ symbolId: quote.symbol_id }, (err, response) => {
            if (err) {
                console.error('Error acknowledging quote:', err);
            } else {
                console.log('Quote acknowledged');
                // Increment the acknowledgment counter
                acknowledgmentCounter.inc({ symbol: quote.symbol_id });
            }

            // Calculate and record the processing duration
            const duration = process.hrtime(startTime);
            const durationInSeconds = duration[0] + duration[1] / 1e9;
            quoteProcessingDuration.observe({ symbol: quote.symbol_id }, durationInSeconds);
        });
    });

    call.on('end', () => {
        console.log('Stream ended.');
        // Flush the remaining writes and close the InfluxDB connection
        writeApi.close()
            .then(() => {
                console.log('InfluxDB write finished');
            })
            .catch((e) => {
                console.error('Error closing InfluxDB connection:', e);
            });
    });

    call.on('error', (err) => {
        console.error('Error:', err);
    });
};

// Start the Prometheus metrics server
const server = http.createServer(async (req, res) => {
    if (req.url === '/metrics') {
        res.setHeader('Content-Type', register.contentType);
        res.end(await register.metrics());
    } else {
        res.statusCode = 404;
        res.end('Not Found');
    }
});

const PORT = process.env.PROMETHEUS_PORT;
server.listen(PORT, () => {
    console.log(`Prometheus metrics server listening on port ${PORT}`);
});

streamQuotes();
