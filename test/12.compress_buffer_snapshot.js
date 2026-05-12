'use strict';

/* global describe, it, before, after */

var Client  = require('../lib/client');

require('chai').should();

/**
 * Race condition test for Client._compressMessageSet.
 *
 * Root cause:
 *   _compressMessageSet does:
 *     buffer = self.protocol.write().MessageSet(messageSet).result;  // view onto shared Writer buffer
 *     return compress(buffer, codec).then(...);                       // async snappy.compress (@napi-rs)
 *
 *   @napi-rs/snappy.compress() borrows the Buffer by reference (NAPI convention before 3.0)
 *   and reads its bytes on a worker thread asynchronously. If another protocol.write()
 *   runs on the same JS Client between the call and the worker read, the shared Writer
 *   buffer is overwritten and snappy compresses corrupt bytes. The resulting batch goes
 *   to Kafka with valid outer CRC over the corrupt bytes; inner CRC and value lengths
 *   are inconsistent → consumer "Failed to decompress message ... RangeError".
 *
 *   Verified empirically: snappy.compress(buf) followed by buf.fill(0xFF) produces a
 *   compressed payload that decompresses to all 0xFF, proving the Buffer is read from
 *   the worker AFTER JS modifies it. This is the actual bug.
 *
 *   Symptom seen in production: corrupt message at sirv-pubsub-fs:0@77 with
 *     declared valueLen=595, actual bytes available=394
 *     JSON truncated at "...image/vnd.microsoft."
 *     inner CRC stored=0xaa2a2423, computed=0xbe1cc589
 *
 * Fix: snapshot the buffer (Buffer.from) before passing to async compress.
 */

describe('_compressMessageSet shared-buffer race', function () {
    var client;

    before(function () {
        client = new Client({ clientId: 'test-compress-race' });
        client.warn = function () {}; // silence
    });

    after(function () {
        return client.end();
    });

    it('compressed output reflects the messageSet that was serialized, not later writer state',
        function () {
            // Serialize a real MessageSet, then immediately reset+overwrite the shared writer
            // buffer (this simulates another protocol.write() racing with async compress).
            // The compressed payload should still represent the ORIGINAL MessageSet.
            var messageSet = [{
                offset: 0,
                message: {
                    magicByte: 0,
                    attributes: { codec: 0 },
                    key: Buffer.from('test-key'),
                    value: Buffer.from(JSON.stringify({
                        type: 'new',
                        filename: '/icons/favicon0.ico',
                        stats: { size: 5686, contentType: 'image/vnd.microsoft.icon' }
                    }))
                }
            }];

            var resultPromise = client._compressMessageSet(messageSet, 2 /* SNAPPY */);

            // Synchronously overwrite the underlying writer buffer with junk BEFORE the
            // async snappy worker has a chance to read it. Without the fix this is what
            // a parallel client.protocol.write() would do.
            client.protocol.writer.buffer.fill(0xFF);

            return resultPromise.then(function (compressed) {
                var value, v;
                compressed.should.be.an('array').with.lengthOf(1);
                value = compressed[0].message.value;
                value.should.be.instanceof(Buffer);

                // Decompress and parse — should recover the original MessageSet, not 0xFF junk.
                return client._decompressMessageSet({
                    value: value,
                    attributes: { codec: 2 }
                }).then(function (parsed) {
                    parsed.should.be.an('array').with.lengthOf(1);
                    parsed[0].message.key.toString().should.equal('test-key');
                    v = JSON.parse(parsed[0].message.value.toString());
                    v.type.should.equal('new');
                    v.filename.should.equal('/icons/favicon0.ico');
                    v.stats.contentType.should.equal('image/vnd.microsoft.icon');
                });
            });
        });

    it('snappy.compress does not synchronously copy the input buffer (regression test for assumption)',
        function () {
            // This guards the assumption the fix relies on. If a future snappy version
            // changes semantics and copies sync, this test breaks and the fix can be
            // simplified or removed.
            var snappy = require('snappy');
            var buf = Buffer.from('hello-world-original-data-that-is-long-enough-to-compress');
            var p = snappy.compress(buf);
            buf.fill(0xFF);
            return p.then(function (compressed) {
                var decompressed, allFF;
                decompressed = snappy.uncompressSync(compressed);
                allFF = decompressed.every(function (b) { return b === 0xFF; });
                allFF.should.equal(true,
                    '@napi-rs/snappy must read the input Buffer asynchronously on a worker ' +
                    'thread. If this changes (e.g. NAPI-RS 3.0 enforces sync copy), the fix ' +
                    'in _compressMessageSet may become unnecessary. Currently it is required.');
            });
        });
});
