<template>
    <div>
        <h1>Crypto Stream</h1>
        <button @click="streamQuotes">Stream Quotes</button>
        <div v-if="quotes.length">
            <h2>Quotes:</h2>
            <ul>
                <li v-for="quote in quotes" :key="quote.symbol_id">
                    {{ quote }}
                </li>
            </ul>
        </div>
    </div>
</template>

<script>
import { CryptoStreamClient } from './proto/crypto_grpc_web_pb';
import { Quote, Empty } from './proto/crypto_pb';

export default {
    data() {
        return {
            quotes: [],
            client: new CryptoStreamClient('http://localhost:8085'), // Change the URL as needed
        };
    },
    methods: {
        streamQuotes() {
            const request = new Empty();
            const stream = this.client.streamQuotes(request, {});

            stream.on('data', (quote) => {
                this.quotes.push(quote.toObject());
            });

            stream.on('error', (err) => {
                console.error('Stream error:', err);
            });

            stream.on('end', () => {
                console.log('Stream ended');
            });
        },
    },
};
</script>

<style>
/* Add your styles here */
</style>

