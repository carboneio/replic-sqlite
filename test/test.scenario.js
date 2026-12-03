/**
 * Scenarios with several peers connected by in-memory sockets.
 *
 * They use only the public API and internal functions available in all versions, to compare the recovery
 * of the patches of dead peers between versions:
 *   REPLIC_SQLITE_LIB=/absolute/path/to/lib/index.js ./node_modules/.bin/mocha test/test.scenario.js --exit
 */
const assert = require('assert');
const path = require('path');
const EventEmitter = require('events');
const Database = require('better-sqlite3');
const MockDate = require('mockdate');
const SQLiteOnSteroid = require(process.env.REPLIC_SQLITE_LIB ?? '../lib/index.js');

const PRE_BUILT_EXTENSION_PATH = path.join(__dirname, '..', 'build', 'Release', 'keep_last');
const MAX_PEER_DISCONNECTION_TOLERANCE_MS = 10;
const MESSAGE_TYPE_NAMES = { 10 : 'PATCH', 20 : 'PING', 30 : 'MISSING_PATCH', 40 : 'LOST_PEERS_REQUEST' };

const testSchema = `
  CREATE TABLE testA (
    id            INTEGER NOT NULL,
    tenantId      INTEGER NOT NULL,
    name          TEXT,
    PRIMARY KEY (id, tenantId)
  ) STRICT;

  CREATE TABLE testA_patches (
    _patchedAt    INTEGER  NOT NULL,
    _sequenceId   INTEGER  NOT NULL,
    _peerId       INTEGER  NOT NULL,
    id            INTEGER NOT NULL,
    tenantId      INTEGER NOT NULL,
    name          TEXT
  ) STRICT;

  CREATE INDEX testA_patches_at_idx ON testA_patches (_patchedAt);
`;

describe('scenarios', function () {
  let nodes, network;

  beforeEach(function () {
    nodes = [];
    network = new Network();
  });

  afterEach(function () {
    MockDate.reset();
    for (const _node of nodes) {
      _node.app.exit();
      _node.db.close();
    }
  });

  function createNode (peerId, db = new Database(':memory:')) {
    const _app = SQLiteOnSteroid(db, peerId, { maxPeerDisconnectionToleranceMs : MAX_PEER_DISCONNECTION_TOLERANCE_MS, preBuiltExtensionPath : PRE_BUILT_EXTENSION_PATH });
    _app.migrate([{ up : testSchema, down : '' }]);
    const _node = { app : _app, db };
    nodes.push(_node);
    return _node;
  }

  function write (node, nbRows, name) {
    for (let i = 1; i <= nbRows; i++) {
      node.app.upsert('testA', { id : i, tenantId : node.app.myPeerId, name : `${name}-${i}` });
    }
  }

  async function heartbeats (aliveNodes, nb = 1) {
    for (let i = 0; i < nb; i++) {
      for (const _node of aliveNodes) {
        _node.app._heartBeat();
      }
      await network.settle();
    }
  }

  it('should recover the patches of a dead peer, born after the backup, on a new peer started from this backup', async function () {
    const _start = Date.now();
    MockDate.set(_start);
    const _node1 = createNode(1);
    const _node2 = createNode(2);
    network.connect(_node1, _node2);
    write(_node1, 5, 'before-backup');
    write(_node2, 5, 'before-backup');
    await heartbeats([_node1, _node2], 2);
    const _backup = _node1.db.serialize();

    // Peer 10 is born after the backup, writes, then dies
    MockDate.set(_start + 1000 * 60);
    const _node10 = createNode(10);
    network.connect(_node10, _node1);
    network.connect(_node10, _node2);
    write(_node10, 20, 'dead');
    await heartbeats([_node1, _node2, _node10], 2);
    network.disconnect(_node10, _node1);
    network.disconnect(_node10, _node2);
    await new Promise((resolve) => setTimeout(resolve, MAX_PEER_DISCONNECTION_TOLERANCE_MS * 3)); // peer 10 is dead
    write(_node1, 5, 'after-death');
    write(_node2, 5, 'after-death');
    await heartbeats([_node1, _node2], 2);

    // A new peer starts from the backup, later
    MockDate.set(_start + 1000 * 60 * 20);
    const _node30 = createNode(30, new Database(_backup));
    network.connect(_node30, _node1);
    network.connect(_node30, _node2);
    network.resetStats();
    const _alive = [_node1, _node2, _node30];
    const _expectedRows = readRows(_node1.db);
    assert.strictEqual(_expectedRows.filter(row => row.tenantId === 10).length, 20);
    let _nbHeartbeats = 0;
    while (_nbHeartbeats < 40 && JSON.stringify(readRows(_node30.db)) !== JSON.stringify(_expectedRows)) {
      await heartbeats(_alive);
      _nbHeartbeats++;
    }
    network.report(`new peer recovered in ${_nbHeartbeats} heartbeats`);
    assert.deepStrictEqual(readRows(_node30.db), _expectedRows);
    assert.deepStrictEqual(readRows(_node2.db), _expectedRows);
  });

  for (const _nbDeadPeers of [0, 100, 300]) {
    it(`should measure the size of pings in a farm of 100 peers, with ${_nbDeadPeers} dead peers`, async function () {
      const _node = createNode(1);
      let _ping = null;
      for (let _peerId = 2; _peerId <= 100; _peerId++) {
        const _send = (_peerId === 2) ? (msg) => (_ping = msg) : () => {};
        _node.app.addRemotePeer(_peerId, { send : _send });
        receivePatch(_node.app, _peerId, 1);
      }
      for (let i = 0; i < _nbDeadPeers; i++) {
        const _peerId = 1000 + i;
        _node.app.addRemotePeer(_peerId, { send : () => {} });
        receivePatch(_node.app, _peerId, 1);
        _node.app.closeRemotePeer(_peerId);
      }
      await new Promise((resolve) => setTimeout(resolve, MAX_PEER_DISCONNECTION_TOLERANCE_MS * 3)); // dead peers are cleaned
      _node.app._generatePingStatMessage(false);
      const _pingSize = JSON.stringify(_ping).length;
      console.log(`      ping size: ${_pingSize} bytes, ${(_pingSize * 100 * 99 / 1e6).toFixed(2)} MB sent by the farm at each heartbeat`);
      assert.ok(_pingSize > 0);
    });
  }
});

/**
 * In-memory network: messages are delivered asynchronously, and counted by type
 */
class Network {
  constructor () {
    this.nbPendingMessages = 0;
    this.sockets = {};
    this.resetStats();
  }

  resetStats () {
    this.stats = {};
  }

  connect (nodeA, nodeB) {
    const _socketToB = this._createSocket(); // used by A to communicate with B
    const _socketToA = this._createSocket(); // used by B to communicate with A
    _socketToB.remote = _socketToA;
    _socketToA.remote = _socketToB;
    this.sockets[`${nodeA.app.myPeerId}-${nodeB.app.myPeerId}`] = _socketToB;
    this.sockets[`${nodeB.app.myPeerId}-${nodeA.app.myPeerId}`] = _socketToA;
    nodeA.app.addRemotePeer(nodeB.app.myPeerId, _socketToB);
    nodeB.app.addRemotePeer(nodeA.app.myPeerId, _socketToA);
  }

  disconnect (nodeA, nodeB) {
    this.sockets[`${nodeA.app.myPeerId}-${nodeB.app.myPeerId}`].isClosed = true;
    this.sockets[`${nodeB.app.myPeerId}-${nodeA.app.myPeerId}`].isClosed = true;
    nodeA.app.closeRemotePeer(nodeB.app.myPeerId);
    nodeB.app.closeRemotePeer(nodeA.app.myPeerId);
  }

  _createSocket () {
    const _socket = new EventEmitter();
    _socket.send = (msg) => {
      if (_socket.isClosed === true) {
        return;
      }
      const _name = MESSAGE_TYPE_NAMES[msg.type] ?? msg.type;
      const _stat = this.stats[_name] ?? (this.stats[_name] = { nb : 0, bytes : 0 });
      _stat.nb++;
      _stat.bytes += JSON.stringify(msg).length;
      this.nbPendingMessages++;
      setImmediate(() => {
        this.nbPendingMessages--;
        if (_socket.isClosed !== true) {
          _socket.remote.emit('message', msg);
        }
      });
    };
    return _socket;
  }

  // Waits until all messages are delivered, and received patches are saved (next event loop)
  async settle () {
    do {
      await new Promise(setImmediate);
      await new Promise(setImmediate);
    } while (this.nbPendingMessages > 0);
  }

  report (title) {
    const _types = Object.keys(this.stats).sort();
    console.log(`      ${title}. Messages: ${_types.map(type => `${type} ${this.stats[type].nb} (${this.stats[type].bytes} bytes)`).join(', ')}`);
  }
}

function receivePatch (app, peerId, seq) {
  const _at = (Date.now() - 1000 * 60 * 30 - 1735689600000) * (2 ** 13) + seq;
  app._onPatchReceivedFromPeers({ type : 10, at : _at, peer : peerId, seq, ver : 1, tab : 'testA', delta : { id : seq, tenantId : peerId, name : `${peerId}-${seq}` } });
  app._flushReceivedPatches();
}

function readRows (db) {
  return db.prepare('SELECT * FROM testA ORDER BY tenantId, id').all();
}
