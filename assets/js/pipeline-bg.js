// Background: a streaming data pipeline. Events leave source systems (left), fan in to an
// ingestion hub, pass through Bronze -> Silver -> Gold layers and land in serving tables.
// At Silver, some records fail validation (red, dropped) and some are duplicates (absorbed).
(function () {
  const canvas = document.getElementById('pipeline-bg');
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  // Tuning knobs
  const SPEED = 0.85;        // packet speed, px per frame
  const DENSITY = 7500;      // one packet in flight per this many px^2 (smaller = busier)
  const REJECT = 0.07;       // share of records failing validation at Silver
  const DUPLICATE = 0.05;    // share of records dropped as duplicates at Silver
  const TAIL = 9;            // tail length, in frames

  const RAW = [110, 200, 235], BRONZE = [214, 142, 82], SILVER = [205, 214, 230],
        GOLD = [240, 190, 90], REJECTED = [255, 93, 108];
  // gap = vertical px per node in that column; colour = what a packet becomes after passing it
  const STAGES = [
    { gap: 95,  color: RAW,    shape: 'dot' },     // sources
    { gap: 260, color: RAW,    shape: 'hub' },     // ingestion (Event Hubs / Kafka)
    { gap: 165, color: BRONZE, shape: 'ring' },
    { gap: 165, color: SILVER, shape: 'ring' },
    { gap: 200, color: GOLD,   shape: 'ring' },
    { gap: 140, color: GOLD,   shape: 'table' },   // serving tables
  ];
  const SILVER_STAGE = 3;

  // edges and nodes live on a static layer underneath the moving packets
  const base = document.createElement('canvas');
  base.setAttribute('aria-hidden', 'true');
  base.style.cssText = 'position:fixed;inset:0;z-index:-3;pointer-events:none';
  canvas.before(base);
  const bctx = base.getContext('2d');

  let W, H, dpr, columns, nodes, packets, maxPackets, spawnRate, spawnAcc, raf;

  const rgba = (c, a) => `rgba(${c[0]}, ${c[1]}, ${c[2]}, ${a})`;
  const pick = (arr) => arr[Math.floor(Math.random() * arr.length)];

  function point(e, t) {
    const u = 1 - t;
    return [
      u * u * u * e.ax + 3 * u * u * t * e.c1x + 3 * u * t * t * e.c2x + t * t * t * e.bx,
      u * u * u * e.ay + 3 * u * u * t * e.c1y + 3 * u * t * t * e.c2y + t * t * t * e.by,
    ];
  }

  function link(a, b) {
    const dx = (b.x - a.x) * 0.5;
    const e = { a, b, ax: a.x, ay: a.y, bx: b.x, by: b.y, c1x: a.x + dx, c1y: a.y, c2x: b.x - dx, c2y: b.y, len: 0 };
    let [px, py] = [a.x, a.y];
    for (let i = 1; i <= 20; i++) {
      const [x, y] = point(e, i / 20);
      e.len += Math.hypot(x - px, y - py); px = x; py = y;
    }
    a.out.push(e); b.ins++;
  }

  function setup() {
    dpr = Math.min(window.devicePixelRatio || 1, 2);
    W = window.innerWidth; H = Math.max(window.innerHeight, screen.height || 0);
    for (const [c, x] of [[canvas, ctx], [base, bctx]]) {
      c.width = W * dpr; c.height = H * dpr;
      c.style.width = W + 'px'; c.style.height = H + 'px';
      x.setTransform(dpr, 0, 0, dpr, 0, 0);
    }

    // nodes: one column per stage, evenly spread across the width
    const narrow = W < 700, padX = Math.max(24, W * 0.035);
    columns = []; nodes = [];
    STAGES.forEach((st, c) => {
      const x = padX + (W - 2 * padX) * c / (STAGES.length - 1);
      const n = Math.max(2, Math.round(H / (st.gap * (narrow ? 1.3 : 1))));
      const step = H / n, col = [];
      for (let i = 0; i < n; i++) {
        const node = {
          x: x + (Math.random() - 0.5) * Math.min(50, W * 0.03),
          y: step * (i + 0.5) + (Math.random() - 0.5) * step * 0.45,
          stage: c, out: [], ins: 0, pulse: 0, pulseColor: st.color,
        };
        col.push(node); nodes.push(node);
      }
      columns.push(col);
    });

    // edges: each node feeds its nearest one or two nodes in the next column,
    // and every node gets at least one input
    for (let c = 0; c < columns.length - 1; c++) {
      const A = columns[c], B = columns[c + 1];
      for (const a of A) {
        const near = B.slice().sort((p, q) => Math.abs(p.y - a.y) - Math.abs(q.y - a.y));
        const k = Math.random() < 0.45 ? 2 : 1;
        for (let i = 0; i < k && i < near.length; i++) link(a, near[i]);
      }
      for (const b of B) {
        if (b.ins) continue;
        const a = A.slice().sort((p, q) => Math.abs(p.y - b.y) - Math.abs(q.y - b.y))[0];
        link(a, b);
      }
    }
    drawBase();

    // steady state: packets in flight ≈ spawn rate × time to cross the screen
    maxPackets = Math.round(W * H / DENSITY);
    spawnRate = maxPackets / (W * 1.2 / SPEED);
    spawnAcc = 0;
    packets = [];
    // warm up off-screen so the page opens on a pipeline already in full flow
    for (let i = 0, n = Math.ceil(W * 1.2 / SPEED); i < n; i++) step(false);
  }

  function drawBase() {
    bctx.clearRect(0, 0, W, H);
    bctx.lineWidth = 1;
    bctx.strokeStyle = 'rgba(140, 170, 220, 0.11)';
    bctx.beginPath();
    for (const n of nodes)
      for (const e of n.out) { bctx.moveTo(e.ax, e.ay); bctx.bezierCurveTo(e.c1x, e.c1y, e.c2x, e.c2y, e.bx, e.by); }
    bctx.stroke();

    for (const n of nodes) {
      const st = STAGES[n.stage], c = st.color;
      // soft halo
      const g = bctx.createRadialGradient(n.x, n.y, 0, n.x, n.y, 14);
      g.addColorStop(0, rgba(c, 0.16)); g.addColorStop(1, rgba(c, 0));
      bctx.fillStyle = g; bctx.fillRect(n.x - 14, n.y - 14, 28, 28);

      bctx.fillStyle = '#080c18';
      bctx.strokeStyle = rgba(c, 0.7);
      bctx.lineWidth = 1.4;
      bctx.beginPath();
      if (st.shape === 'dot') {
        bctx.fillStyle = rgba(c, 0.75);
        bctx.arc(n.x, n.y, 2.2, 0, 6.283); bctx.fill();
        continue;
      } else if (st.shape === 'hub') {
        bctx.roundRect ? bctx.roundRect(n.x - 6, n.y - 14, 12, 28, 4) : bctx.rect(n.x - 6, n.y - 14, 12, 28);
      } else if (st.shape === 'table') {
        bctx.rect(n.x - 5, n.y - 4, 10, 8);
      } else {
        bctx.arc(n.x, n.y, 4.2, 0, 6.283);
      }
      bctx.fill(); bctx.stroke();
      if (st.shape === 'table') {   // a header row, so it reads as a table
        bctx.beginPath(); bctx.moveTo(n.x - 5, n.y - 1); bctx.lineTo(n.x + 5, n.y - 1); bctx.stroke();
      }
    }
  }

  function spawn() {
    const src = pick(columns[0]);
    packets.push({ e: pick(src.out), t: 0, v: SPEED * (0.7 + Math.random() * 0.6),
                   c: RAW, x: src.x, y: src.y, tail: [], state: 'flow', age: 0 });
  }

  // returns false when the packet is finished
  function arrive(p) {
    const n = p.e.b, st = STAGES[n.stage];
    p.x = n.x; p.y = n.y;
    n.pulse = 1; n.pulseColor = st.color;
    p.c = st.color;
    if (n.stage === SILVER_STAGE) {
      const r = Math.random();
      if (r < REJECT) {
        p.state = 'reject'; p.c = REJECTED; n.pulseColor = REJECTED;
        p.vx = 0.25 + Math.random() * 0.5; p.vy = -0.6 - Math.random() * 0.4;
        return true;
      }
      if (r < REJECT + DUPLICATE) { p.state = 'dup'; return true; }
    }
    if (!n.out.length) return false;   // landed in a serving table
    p.e = pick(n.out); p.t = 0;
    return true;
  }

  function step(draw) {
    spawnAcc += spawnRate;
    while (spawnAcc >= 1) { spawnAcc--; if (packets.length < maxPackets) spawn(); }

    if (draw) ctx.clearRect(0, 0, W, H);
    for (let i = packets.length - 1; i >= 0; i--) {
      const p = packets[i];
      let alive = true, alpha = 1;
      if (p.state === 'flow') {
        p.t += p.v / p.e.len;
        if (p.t >= 1) alive = arrive(p);
        else [p.x, p.y] = point(p.e, p.t);
      } else if (p.state === 'reject') {
        // falls out of the pipeline and fades
        p.vy += 0.035; p.x += p.vx; p.y += p.vy;
        alpha = 1 - ++p.age / 80; alive = alpha > 0;
      } else {
        // duplicate: absorbed by the node
        alpha = 1 - ++p.age / 30; alive = alpha > 0;
      }
      if (!alive) { packets.splice(i, 1); continue; }

      p.tail.push(p.x, p.y);
      if (p.tail.length > TAIL * 2) p.tail.splice(0, 2);
      if (!draw) continue;

      if (p.tail.length >= 4) {
        ctx.lineWidth = 1.2;
        ctx.strokeStyle = rgba(p.c, 0.28 * alpha);
        ctx.beginPath(); ctx.moveTo(p.tail[0], p.tail[1]);
        for (let j = 2; j < p.tail.length; j += 2) ctx.lineTo(p.tail[j], p.tail[j + 1]);
        ctx.stroke();
      }
      ctx.fillStyle = rgba(p.c, 0.85 * alpha);
      ctx.beginPath(); ctx.arc(p.x, p.y, p.state === 'dup' ? 1.6 * alpha + 0.4 : 1.7, 0, 6.283); ctx.fill();
    }

    // nodes pulse briefly when a record passes through
    if (draw) ctx.lineWidth = 1;
    for (const n of nodes) {
      if (n.pulse <= 0) continue;
      n.pulse -= 0.035;
      if (!draw || n.pulse <= 0 || n.stage === 0) continue;
      ctx.strokeStyle = rgba(n.pulseColor, 0.45 * n.pulse);
      ctx.beginPath(); ctx.arc(n.x, n.y, 6 + (1 - n.pulse) * 10, 0, 6.283); ctx.stroke();
    }
  }

  function loop() {
    step(true);
    raf = requestAnimationFrame(loop);
  }

  function start() {
    cancelAnimationFrame(raf);
    setup();
    if (reduceMotion) step(true);   // one still frame
    else loop();
  }

  let t;
  // restart only when the width changes (mobile address bars change the height while scrolling)
  window.addEventListener('resize', () => {
    if (window.innerWidth === W) return;
    clearTimeout(t); t = setTimeout(start, 200);
  });
  document.addEventListener('visibilitychange', () => {
    cancelAnimationFrame(raf);
    if (!document.hidden && !reduceMotion) loop();
  });
  start();
})();
