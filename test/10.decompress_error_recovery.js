'use strict';

/* global describe, it, before, after */

var fs      = require('fs');
var path    = require('path');
var Promise = require('bluebird');
var Client  = require('../lib/client');
var _       = require('lodash');

require('chai').should();

/**
 * Tests for decompress error recovery in client.js.
 *
 * When a compressed message fails to decompress (corrupt data, partial batch,
 * bin-protocol parse error), the .catch handler must return a placeholder
 * with the original offset, not undefined. Otherwise:
 *
 * 1. `_.flatten()` propagates undefined into p.messageSet
 * 2. `base_consumer.js:73` `_.last(p.messageSet).offset + 1` crashes
 *    with `TypeError: Cannot read properties of undefined (reading 'offset')`
 * 3. The consumer offset never advances → infinite loop on the corrupt batch
 *
 * Observed in production: `sirv-pubsub-fs:0@77` looped 5000+ times in 10 minutes.
 */

describe('client.js decompress catch handler', function () {
    var clientSource;

    before(function () {
        clientSource = fs.readFileSync(path.resolve(__dirname, '../lib/client.js'), 'utf8');
    });

    it('decompress .catch handler returns a placeholder with offset', function () {
        // The catch must NOT just call self.error() and return undefined.
        // It must return something that flatten()/last().offset can handle.
        var hasPlaceholder = /\.catch\s*\(\s*function\s*\(\s*err\s*\)\s*\{[\s\S]*?Failed to decompress message[\s\S]*?return\s*\[\s*\{[^}]*offset\s*:\s*m\.offset/.test(clientSource);

        hasPlaceholder.should.equal(true,
            'client.js _decompressMessageSet .catch must return [{offset: m.offset, ...}] ' +
            'so that _.flatten does not produce undefined and base_consumer.js:73 ' +
            'can read _.last(p.messageSet).offset without crashing.\n\n' +
            'Current code at client.js:463:\n' +
            '    return self._decompressMessageSet(m.message).catch(function (err) {\n' +
            '        self.error("Failed to decompress...", err);\n' +
            '    });\n\n' +
            'Required fix:\n' +
            '    return self._decompressMessageSet(m.message).catch(function (err) {\n' +
            '        self.error("Failed to decompress...", err);\n' +
            '        return [{ offset: m.offset, _failed: true }];\n' +
            '    });\n');
    });
});

describe('flow simulation: corrupt decompress does not produce undefined in messageSet', function () {
    var client;

    before(function () {
        client = new Client({ clientId: 'test-decompress-recovery' });
        client.error = function () {}; // silence
    });

    // Replicate the EXACT code path from client.js (lines 458-469) inline,
    // using the catch handler that the source-level test enforces above.
    // This proves that with the fixed catch handler the downstream code
    // (base_consumer.js:73) does not crash.
    function processBatch(messageSet, topic, partition) {
        return Promise.map(messageSet, function (m) {
            if (m.message.attributes.codec === 0) {
                return Promise.resolve(m);
            }
            return client._decompressMessageSet(m.message).catch(function (err) {
                client.error('Failed to decompress message at', topic + ':' + partition + '@' + m.offset, err);
                return [{ offset: m.offset, _failed: true }]; // the fix
            });
        })
        .then(function (newMessageSet) {
            return _.flatten(newMessageSet);
        });
    }

    it('flat messageSet contains no undefined when decompress fails', function () {
        var orig = client._decompressMessageSet;
        client._decompressMessageSet = function () {
            return Promise.reject(new Error('Trying to access beyond buffer length'));
        };

        return processBatch([
            { offset: 77, message: { attributes: { codec: 2 }, value: Buffer.from('x') } }
        ], 'sirv-pubsub-fs', 0).then(function (flat) {
            flat.should.not.contain(undefined);
            flat.should.have.lengthOf(1);
            flat[0].should.have.property('offset', 77);
        }).finally(function () {
            client._decompressMessageSet = orig;
        });
    });

    it('base_consumer.js:73 pattern _.last(messageSet).offset + 1 works after failed decompress', function () {
        var orig = client._decompressMessageSet;
        client._decompressMessageSet = function () {
            return Promise.reject(new Error('corrupt'));
        };

        return processBatch([
            { offset: 77, message: { attributes: { codec: 2 }, value: Buffer.from('x') } }
        ], 'sirv-pubsub-fs', 0).then(function (flat) {
            // This is the exact line that crashed in production:
            //   s.offset = _.last(p.messageSet).offset + 1;
            var newOffset;
            (function () {
                newOffset = _.last(flat).offset + 1;
            }).should.not.throw(TypeError);
            newOffset.should.equal(78);
        }).finally(function () {
            client._decompressMessageSet = orig;
        });
    });

    it('mixed valid + failed batch: last offset preserved for advancement', function () {
        var orig = client._decompressMessageSet;
        var callCount = 0;
        var newOffset;
        client._decompressMessageSet = function () {
            callCount++;
            if (callCount === 1) {
                return Promise.resolve([
                    { offset: 10, message: { key: Buffer.from('a'), value: Buffer.from('1'), attributes: { codec: 0 } } },
                    { offset: 11, message: { key: Buffer.from('b'), value: Buffer.from('2'), attributes: { codec: 0 } } }
                ]);
            }
            return Promise.reject(new Error('corrupt'));
        };

        return processBatch([
            { offset: 10, message: { attributes: { codec: 2 }, value: Buffer.from('x') } },
            { offset: 12, message: { attributes: { codec: 2 }, value: Buffer.from('x') } }
        ], 'sirv-pubsub-fs', 0).then(function (flat) {
            flat.should.not.contain(undefined);
            flat.should.have.lengthOf(3); // 2 decompressed + 1 placeholder

            newOffset = _.last(flat).offset + 1;
            newOffset.should.equal(13); // advance past offset 12 (failed)
        }).finally(function () {
            client._decompressMessageSet = orig;
        });
    });
});
