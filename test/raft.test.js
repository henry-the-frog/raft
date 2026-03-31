import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { RaftNode, STATES } from '../src/index.js';

function deliver(msgs, nodes) {
  for (const msg of msgs) {
    const target = nodes.find(n => n.id === msg.to);
    if (target) target.receive(msg);
  }
}

describe('Single node', () => {
  it('should elect itself as leader', () => {
    const node = new RaftNode('A', []);
    node.startElection();
    assert.equal(node.state, STATES.LEADER);
    assert.equal(node.currentTerm, 1);
  });
});

describe('Election', () => {
  it('should elect leader with majority', () => {
    const a = new RaftNode('A', ['B', 'C']);
    const b = new RaftNode('B', ['A', 'C']);
    const c = new RaftNode('C', ['A', 'B']);
    const nodes = [a, b, c];

    // A starts election
    a.startElection();
    deliver(a.flush(), nodes);
    // B and C process RequestVote and reply
    deliver(b.flush(), nodes);
    deliver(c.flush(), nodes);

    assert.equal(a.state, STATES.LEADER);
    assert.equal(a.currentTerm, 1);
  });
  it('should increment term', () => {
    const a = new RaftNode('A', ['B']);
    a.startElection();
    assert.equal(a.currentTerm, 1);
    a.startElection();
    assert.equal(a.currentTerm, 2);
  });
});

describe('Log replication', () => {
  it('should replicate to followers', () => {
    const a = new RaftNode('A', ['B', 'C']);
    const b = new RaftNode('B', ['A', 'C']);
    const c = new RaftNode('C', ['A', 'B']);
    const nodes = [a, b, c];

    // Elect A
    a.startElection();
    deliver(a.flush(), nodes);
    deliver(b.flush(), nodes);
    deliver(c.flush(), nodes);

    // Append command
    a.appendCommand('SET x=1');
    deliver(a.flush(), nodes);

    assert.equal(b.log.length, 1);
    assert.equal(c.log.length, 1);
    assert.equal(b.log[0].command, 'SET x=1');
  });

  it('should commit with majority', () => {
    const a = new RaftNode('A', ['B', 'C']);
    const b = new RaftNode('B', ['A', 'C']);
    const c = new RaftNode('C', ['A', 'B']);
    const nodes = [a, b, c];

    a.startElection();
    deliver(a.flush(), nodes);
    deliver(b.flush(), nodes); deliver(c.flush(), nodes);

    a.appendCommand('SET x=1');
    deliver(a.flush(), nodes);
    deliver(b.flush(), nodes); deliver(c.flush(), nodes);

    assert.equal(a.commitIndex, 0);
    assert.deepEqual(a.applied, ['SET x=1']);
  });
});

describe('State', () => {
  it('should start as follower', () => {
    assert.equal(new RaftNode('X', ['Y']).state, STATES.FOLLOWER);
  });
  it('should reject commands when not leader', () => {
    const node = new RaftNode('A', ['B']);
    assert.throws(() => node.appendCommand('cmd'));
  });
});
