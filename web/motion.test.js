const test = require('node:test');
const assert = require('node:assert/strict');
const FleetMotion = require('./motion.js');

const fix = (at,lon,lat=0) => ({id:'car',at,lon,lat});

test('smooth linear movement follows each leg even when batches arrive unevenly', () => {
  const motion = new FleetMotion();
  const a = fix(0,0), b = fix(1000,10), c = fix(2000,10,10);
  motion.update(a,b,1300);
  assert.deepEqual(motion.position(b,1300),[0,0]);
  assert.deepEqual(motion.position(b,2000),[5,0]);
  motion.update(b,c,2210);
  assert.deepEqual(motion.position(c,2250),[7.5,0]);
  assert.deepEqual(motion.position(c,2500),[10,0]);
  assert.deepEqual(motion.position(c,3000),[10,5]);
  assert.deepEqual(motion.position(c,3500),[10,10]);
  assert.deepEqual(motion.position(c,9000),[10,10]);
  assert.equal(motion.tracks.size,0);
});

test('stopping finishes the last segment then suspends animation', () => {
  const motion = new FleetMotion();
  const a = fix(0,0), b = fix(1000,10), c = fix(2000,10);
  motion.update(a,b,1200);
  motion.update(b,c,2200);
  assert.deepEqual(motion.position(c,2300),[8,0]);
  assert.deepEqual(motion.position(c,2500),[10,0]);
  assert.equal(motion.tracks.size,0);
  motion.update(c,fix(3000,10),3300);
  assert.equal(motion.tracks.size,0);
});

test('gaps and stale packets snap to the latest fix without inventing travel', () => {
  for (const [at,now] of [[3000,3200],[2000,8000]]) {
    const motion = new FleetMotion();
    const a = fix(0,0), b = fix(1000,10), c = fix(at,80);
    motion.update(a,b,1200);
    motion.update(b,c,now);
    assert.deepEqual(motion.position(c,now),[80,0]);
    assert.equal(motion.tracks.size,0);
  }
});
