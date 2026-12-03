import { createSim } from './core/sim.js';
import { FlatView } from './view/flat.js';
import { UI } from './ui.js';
import { stack } from './stacks/celery-rabbitmq-redis.js';

const MAX_STEP = 1 / 30;

const app = {
  stack,
  scenario: stack.scenarios[0],
  sim: null,
  speed: 1,
  paused: false,

  loadScenario(sc) {
    this.scenario = sc;
    this.sim = createSim(this.stack, sc);
    this.sim.engine.onEvent = (e) => this.ui.addLog(e);
    this.ui.scenarioLoaded(sc);
  },

  togglePause() {
    this.paused = !this.paused;
    document.querySelector('#play').textContent = this.paused ? 'Play' : 'Pause';
  },
};

app.view = new FlatView(document.querySelector('#view'), (ref) => app.ui.select(ref));
app.ui = new UI(app);
app.ui.stackLoaded();
app.loadScenario(stack.scenarios[0]);
window.app = app; // for poking at state from devtools

let last = performance.now();
let uiTimer = 0;
function frame(now) {
  const real = Math.min(0.1, (now - last) / 1000);
  last = now;
  if (!app.paused) {
    let dt = real * app.speed;
    while (dt > 0) {
      const h = Math.min(dt, MAX_STEP);
      app.sim.step(h);
      dt -= h;
    }
  }
  app.view.update(app.sim);
  app.view.render();
  uiTimer += real;
  if (uiTimer > 0.2) {
    uiTimer = 0;
    app.ui.refresh();
  }
  requestAnimationFrame(frame);
}
requestAnimationFrame(frame);
