// Overlapping runs, each shown as it ends unless a later one has been (LP-l21).
import { strict as assert } from 'assert';

import { Runs } from '../../runs';

suite('runs', () => {
  test('one run at a time: each is shown', () => {
    const runs = new Runs();
    const first = runs.start();
    assert.equal(runs.show(first), true);
    const second = runs.start();
    assert.equal(runs.overtaken(second), false);
    assert.equal(runs.show(second), true);
    assert.equal(runs.count, 2);
  });

  test('a run that ends while a later one goes on is shown, and the later one is still going', () => {
    const runs = new Runs();
    const first = runs.start();
    const second = runs.start();
    assert.equal(runs.show(first), true);
    assert.equal(runs.overtaken(first), true);
    assert.equal(runs.show(second), true);
    assert.equal(runs.overtaken(second), false);
  });

  test('a run that ends after a later one was shown is not shown', () => {
    const runs = new Runs();
    const first = runs.start();
    const second = runs.start();
    assert.equal(runs.show(second), true);
    assert.equal(runs.show(first), false);
  });

  test('while runs keep starting, each that ends is shown: none waits for the starts to stop', () => {
    const runs = new Runs();
    let going = runs.start();
    let shown = 0;
    for (let i = 0; i < 10; i++) {
      const next = runs.start(); // starts before the one going ends, as on a slow machine
      if (runs.show(going)) {
        shown++;
      }
      going = next;
    }
    assert.equal(shown, 10);
  });
});
