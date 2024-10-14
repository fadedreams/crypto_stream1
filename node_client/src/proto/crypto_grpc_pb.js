// GENERATED CODE -- DO NOT EDIT!

'use strict';
var grpc = require('grpc');
var crypto_pb = require('./crypto_pb.js');

function serialize_crypto_Ack(arg) {
  if (!(arg instanceof crypto_pb.Ack)) {
    throw new Error('Expected argument of type crypto.Ack');
  }
  return Buffer.from(arg.serializeBinary());
}

function deserialize_crypto_Ack(buffer_arg) {
  return crypto_pb.Ack.deserializeBinary(new Uint8Array(buffer_arg));
}

function serialize_crypto_Empty(arg) {
  if (!(arg instanceof crypto_pb.Empty)) {
    throw new Error('Expected argument of type crypto.Empty');
  }
  return Buffer.from(arg.serializeBinary());
}

function deserialize_crypto_Empty(buffer_arg) {
  return crypto_pb.Empty.deserializeBinary(new Uint8Array(buffer_arg));
}

function serialize_crypto_Quote(arg) {
  if (!(arg instanceof crypto_pb.Quote)) {
    throw new Error('Expected argument of type crypto.Quote');
  }
  return Buffer.from(arg.serializeBinary());
}

function deserialize_crypto_Quote(buffer_arg) {
  return crypto_pb.Quote.deserializeBinary(new Uint8Array(buffer_arg));
}


var CryptoStreamService = exports.CryptoStreamService = {
  streamQuotes: {
    path: '/crypto.CryptoStream/StreamQuotes',
    requestStream: false,
    responseStream: true,
    requestType: crypto_pb.Empty,
    responseType: crypto_pb.Quote,
    requestSerialize: serialize_crypto_Empty,
    requestDeserialize: deserialize_crypto_Empty,
    responseSerialize: serialize_crypto_Quote,
    responseDeserialize: deserialize_crypto_Quote,
  },
  acknowledgeQuote: {
    path: '/crypto.CryptoStream/AcknowledgeQuote',
    requestStream: false,
    responseStream: false,
    requestType: crypto_pb.Ack,
    responseType: crypto_pb.Empty,
    requestSerialize: serialize_crypto_Ack,
    requestDeserialize: deserialize_crypto_Ack,
    responseSerialize: serialize_crypto_Empty,
    responseDeserialize: deserialize_crypto_Empty,
  },
};

exports.CryptoStreamClient = grpc.makeGenericClientConstructor(CryptoStreamService);
