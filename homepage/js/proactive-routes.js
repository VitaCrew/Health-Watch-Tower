export function createRoutes(demo, reduceMotion) {
  const layout = demo.querySelector('.proactive-layout');
  const canvas = layout.querySelector('canvas');
  const context = canvas.getContext('2d');
  const stacked = matchMedia('(max-width: 760px)');
  const styles = getComputedStyle(layout);
  const merge = layout.querySelector('[data-demo-merge]');
  const junction = merge.querySelector('.proactive-junction');
  const machine = layout.querySelector('.proactive-machine');
  const endPoints = {
    calendar: [layout.querySelector('[data-demo-calendar]'), merge],
    activity: [layout.querySelector('[data-demo-watch]'), merge],
    notification: [machine, layout.querySelector('.proactive-push-receiver')],
  };
  const colors = {
    calendar: styles.getPropertyValue('--calendar-signal').trim(),
    activity: styles.getPropertyValue('--watch-signal').trim(),
    notification: styles.getPropertyValue('--checkin-signal').trim(),
  };
  const completed = new Set();
  let paths = {};
  let hub;
  let active = null;

  function measure() {
    if (!context) return;
    const bounds = layout.getBoundingClientRect();
    const scale = Math.min(window.devicePixelRatio || 1, 2);
    canvas.width = Math.round(bounds.width * scale);
    canvas.height = Math.round(bounds.height * scale);
    context.setTransform(scale, 0, 0, scale, 0, 0);

    const edge = (element, side) => {
      const box = element.getBoundingClientRect();
      return { x: box[side] - bounds.left, y: box.top + box.height / 2 - bounds.top };
    };

    hub = edge(junction, 'left');
    hub.x += junction.offsetWidth / 2;
    paths = Object.fromEntries(Object.entries(endPoints).map(([name, [source, target]]) => {
      const from = edge(source, 'right');
      const to = edge(target, stacked.matches ? 'right' : 'left');
      const outgoing = name === 'notification';
      const marker = outgoing ? from : to;
      marker.y = hub.y;
      // Inside the machine all routes meet on the same horizontal rail.
      const start = outgoing ? hub : from;
      const finish = outgoing ? to : hub;
      let curve;
      if (stacked.matches) {
        const lane = bounds.width - (name === 'activity' ? 4 : 13);
        curve = [from, { x: lane, y: from.y }, { x: lane, y: to.y }, to];
      } else {
        const elbow = (from.x + to.x) / 2;
        curve = [from, { x: elbow, y: from.y }, { x: elbow, y: to.y }, to];
      }
      return [name, { start, curve, finish }];
    }));
    draw();
  }

  function draw() {
    if (!context) return;
    context.clearRect(0, 0, canvas.width, canvas.height);
    // Keep the moving pulse above the other routes at their shared input.
    const names = Object.keys(paths).filter((name) => name !== active?.name);
    if (active && paths[active.name]) names.push(active.name);
    for (const name of names) {
      const { start, curve: [from, first, second, to], finish } = paths[name];
      const moving = active?.name === name;
      const arrived = completed.has(name);
      context.strokeStyle = colors[name];
      context.lineWidth = moving ? 2.2 : 1.5;
      context.globalAlpha = moving ? 0.88 : (arrived ? 0.62 : 0.28);
      context.beginPath();
      context.moveTo(start.x, start.y);
      context.lineTo(from.x, from.y);
      context.bezierCurveTo(first.x, first.y, second.x, second.y, to.x, to.y);
      context.lineTo(finish.x, finish.y);
      context.stroke();

      context.fillStyle = colors[name];
      for (const point of [start, finish]) {
        context.beginPath();
        context.arc(point.x, point.y, moving || arrived ? 3 : 2.5, 0, Math.PI * 2);
        context.fill();
      }

      if (moving) {
        const leadIn = Math.abs(from.x - start.x);
        const leadOut = Math.abs(finish.x - to.x);
        const bend = Math.max(1, Math.hypot(to.x - from.x, to.y - from.y));
        const distance = active.progress * (leadIn + bend + leadOut);
        if (distance < leadIn) {
          const x = start.x + (from.x - start.x) * distance / leadIn;
          drawPulse(x, start.y, colors[name]);
        } else if (leadOut && distance > leadIn + bend) {
          const x = to.x + (finish.x - to.x) * (distance - leadIn - bend) / leadOut;
          drawPulse(x, finish.y, colors[name]);
        } else {
          const t = (distance - leadIn) / bend;
          const u = 1 - t;
          const coordinate = (key) => u ** 3 * from[key] + 3 * u ** 2 * t * first[key]
            + 3 * u * t ** 2 * second[key] + t ** 3 * to[key];
          drawPulse(coordinate('x'), coordinate('y'), colors[name]);
        }
      }
    }
    if (active?.name === 'merge' && hub) drawMerge(active.progress);
    context.globalAlpha = 1;
  }

  function drawPulse(x, y, color, radius = 17, core = 4.5) {
    const glow = context.createRadialGradient(x, y, 0, x, y, radius);
    glow.addColorStop(0, color);
    glow.addColorStop(1, 'transparent');
    context.globalAlpha = 1;
    context.fillStyle = glow;
    context.fillRect(x - radius, y - radius, radius * 2, radius * 2);
    context.fillStyle = '#fff9ef';
    context.beginPath();
    context.arc(x, y, core, 0, Math.PI * 2);
    context.fill();
  }

  function drawMerge(progress) {
    const { x, y } = hub;
    const approach = Math.max(0, 1 - progress * 4);
    if (approach) {
      drawPulse(x - 9 * approach, y, colors.calendar, 14, 3.5);
      drawPulse(x + 9 * approach, y, colors.activity, 14, 3.5);
      return;
    }
    const expansion = (progress - 0.25) / 0.75;
    context.globalAlpha = (1 - expansion) * 0.9;
    context.strokeStyle = colors.notification;
    context.lineWidth = 1.5;
    context.beginPath();
    context.arc(x, y, 9 + 19 * expansion, 0, Math.PI * 2);
    context.stroke();
    drawPulse(x, y, colors.notification, 28 - 11 * expansion, 6 - 1.5 * expansion);
  }

  function send(name, duration, signal) {
    if (signal.aborted) return Promise.resolve(false);
    if (!context || reduceMotion.matches) {
      completed.add(name);
      draw();
      return Promise.resolve(true);
    }

    demo.dataset.flowActive = name;
    active = { name, progress: 0 };
    measure();
    return new Promise((resolve) => {
      let frame;
      let start;
      function finish(arrived) {
        cancelAnimationFrame(frame);
        signal.removeEventListener('abort', abort);
        active = null;
        delete demo.dataset.flowActive;
        if (arrived) completed.add(name);
        draw();
        resolve(arrived);
      }
      function abort() {
        finish(false);
      }
      function advance(now) {
        start ??= now;
        active.progress = Math.min(1, (now - start) / duration);
        if (active.progress === 1 || reduceMotion.matches) finish(true);
        else {
          draw();
          frame = requestAnimationFrame(advance);
        }
      }
      signal.addEventListener('abort', abort, { once: true });
      frame = requestAnimationFrame(advance);
    });
  }

  const observer = new ResizeObserver(measure);
  const observed = new Set([layout, junction, ...Object.values(endPoints).flat()]);
  for (const element of observed) observer.observe(element);
  stacked.addEventListener('change', measure);
  return {
    send,
    reset() {
      completed.clear();
      draw();
    },
  };
}
