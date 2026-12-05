/* Lumen landing: motion, scroll choreography, mini-UIs */
(() => {
  const hasMotion = window.gsap && window.ScrollTrigger && window.SplitText && window.Lenis;
  const reduce = !hasMotion || matchMedia('(prefers-reduced-motion: reduce)').matches;
  if (hasMotion) gsap.registerPlugin(ScrollTrigger, SplitText);
  const fine = matchMedia('(pointer: fine)').matches;
  const $ = (s, r = document) => r.querySelector(s);
  const $$ = (s, r = document) => [...r.querySelectorAll(s)];
  const GL = () => window.LUMEN && window.LUMEN.S;
  const scrollState = {};
  const setS = (k, v) => {
    scrollState[k] = v;
    const S = GL();
    if (S) S[k] = v;
  };

  const sourceList = $('.marquee-set');
  const repeat = sourceList.cloneNode(true);
  repeat.setAttribute('aria-hidden', 'true');
  sourceList.after(repeat);
  sourceList.closest('.marquee').classList.add('is-looping');

  /* ---------- Smooth scroll ---------- */
  /**
   * Initializes Lenis inertial scrolling engine synchronized with GSAP ScrollTrigger ticker.
   * lagSmoothing is disabled to avoid time-dilation jumps during intensive WebGL rendering frames.
   */
  // RequestAnimationFrame coupling: syncs Lenis wheel interpolation directly with GSAP's internal clock
  let lenis = null;
  if (!reduce) {
    lenis = new Lenis({ lerp: 0.085, smoothWheel: true, wheelMultiplier: 0.95 });
    lenis.on('scroll', ScrollTrigger.update);
    gsap.ticker.add((t) => lenis.raf(t * 1000));
    gsap.ticker.lagSmoothing(0);
  }
  /**
   * Smooth anchor jump navigation:
   * Intercepts in-page hash links, applies a 20px offset to compensate for floating header clearance,
   * and drives a 1.6s Lenis smooth scroll easing animation with native fallback.
   */
  $$('a[href^="#"]').forEach((a) => a.addEventListener('click', (e) => {
    const id = a.getAttribute('href');
    if (id.length < 2 || id === '#proactive' || id === '#cta') return;
    const el = $(id); if (!el) return;
    e.preventDefault();
    lenis ? lenis.scrollTo(el, { offset: id === '#top' ? 0 : -20, duration: 1.6 }) : el.scrollIntoView({ behavior: reduce ? 'auto' : 'smooth' });
  }));

  /* ---------- Nav: tint on scroll, hide on fast down-scroll ---------- */
  /**
   * Directional scroll listener for floating navigation header:
   * Applies backdrop blur styling past 40px scroll depth, hides on continuous downward scroll,
   * and immediately restores visibility upon upward user momentum.
   */
  const nav = $('#nav');
  let lastY = 0;
  // Directional delta thresholding (+/- 4px deadband) prevents micro-jitter toggling during momentum deceleration
  const onScroll = () => {
    const y = scrollY;
    nav.classList.toggle('scrolled', y > 40);
    nav.classList.toggle('hide', y > 600 && y > lastY + 4);
    if (y < lastY - 4) nav.classList.remove('hide');
    lastY = y;
  };
  addEventListener('scroll', onScroll, { passive: true });

  /* ---------- Render the WebGL scene only when a 3D section is on screen ---------- */
  /**
   * Energy-efficient WebGL visibility governor:
   * Monitors all sections marked with [data-gl]; when none intersect the expanded viewport margin,
   * the 60fps render loop pauses to eliminate GPU battery drain.
   */
  const glSections = new Set();
  const closingScene = $('#cta');
  const io = new IntersectionObserver((entries) => {
    entries.forEach((en) => en.isIntersecting ? glSections.add(en.target) : glSections.delete(en.target));
    if (reduce) setS('cta', Number(glSections.has(closingScene)));
    window.LUMEN && window.LUMEN.setActive(glSections.size > 0);
  }, { rootMargin: '10% 0px' });
  $$('[data-gl]').forEach((s) => io.observe(s));

  /* ---------- FAQ ---------- */
  /**
   * Accessible single-open accordion component:
   * Toggles aria-expanded attributes on click and triggers ScrollTrigger.refresh()
   * following CSS height transitions to maintain accurate page scroll markers.
   */
  // Layout reflow callback: triggers GSAP ScrollTrigger marker recalculation once CSS height transition settles
  $$('.qa button').forEach((b) => b.addEventListener('click', () => {
    const qa = b.parentElement, open = !qa.classList.contains('open');
    $$('.qa').forEach((q) => { q.classList.remove('open'); $('button', q).setAttribute('aria-expanded', 'false'); });
    if (open) { qa.classList.add('open'); b.setAttribute('aria-expanded', 'true'); }
    setTimeout(() => ScrollTrigger.refresh(), 600);
  }));

  /* ---------- Magnetic buttons ---------- */
  // Physics-based spring pull: scales translation proportional to pointer displacement from element centroid
  if (fine && !reduce) $$('.magnetic').forEach((el) => {
    el.addEventListener('mousemove', (e) => {
      const r = el.getBoundingClientRect();
      gsap.to(el, { x: (e.clientX - r.left - r.width / 2) * 0.22, y: (e.clientY - r.top - r.height / 2) * 0.3, duration: 0.4, ease: 'power3.out' });
    });
    el.addEventListener('mouseleave', () => gsap.to(el, { x: 0, y: 0, duration: 0.7, ease: 'power3.out' }));
  });

  /* ---------- Morph section stage logic (shared by motion + reduced) ---------- */
  /**
   * Coordinates UI transitions synchronized with WebGL morph states:
   * Manages active stage classes and staggers entrances and exits for stage content.
   * @param {number} i - Target stage index [0, 1, 2]
   */
  const stages = $$('.stage'), railNum = $('#railNum'), railBar = $('#railBar');
  let curStage = -1;
  const showStage = (i) => {
    if (i === curStage) return;
    const prev = curStage; curStage = i;
    railNum.textContent = String(i + 1).padStart(2, '0');
    stages.forEach((s, k) => {
      if (k === i) {
        s.classList.add('on');
        if (!reduce) gsap.fromTo(s.children, { y: 34, opacity: 0, filter: 'blur(8px)' }, { y: 0, opacity: 1, filter: 'blur(0px)', duration: 0.8, ease: 'expo.out', stagger: 0.06, overwrite: true });
      } else if (k === prev && !reduce) {
        gsap.to(s.children, { y: -24, opacity: 0, filter: 'blur(6px)', duration: 0.35, ease: 'power2.in', stagger: 0.02, overwrite: true, onComplete: () => s.classList.remove('on') });
      } else s.classList.remove('on');
    });
  };

  const exampleMcpUrl = 'https://super-planet.example.com/mcp';
  const clientSteps = {
    Claude: 'In Customize → Connectors, add a custom web connector named Super Planet. Use your server’s public HTTPS URL and authorize the connector.',
    ChatGPT: 'In a workspace with custom MCP access, open app settings and add a custom MCP server. Use your server’s public HTTPS URL and its configured authentication.',
    Cursor: 'Add a server named super-planet under mcpServers in your .cursor/mcp.json. Use your HTTPS endpoint as the url, then authorize it in Cursor.',
    'Grok Bot': 'Add a custom connector to Grok Bot using your server’s HTTPS endpoint and Streamable HTTP. Select the authentication configured for your Super Planet deployment.',
  };
  const promptGuides = {
    Hermes: 'https://hermes-agent.nousresearch.com/docs/user-guide/features/mcp',
    OpenClaw: 'https://docs.openclaw.ai/tools/mcp',
  };
  const clientDialog = $('#client-setup');
  const clientPrompt = $('#client-setup-prompt');

  function openClientDialog(name, instructions, docs, prompt = '') {
    $('#client-setup-title').textContent = `Connect ${name} to Super Planet`;
    $('#client-setup-instructions').textContent = instructions;
    const snippet = $('#client-setup-code');
    snippet.hidden = Boolean(prompt);
    $('code', snippet).textContent = prompt ? '' : exampleMcpUrl;
    clientPrompt.hidden = !prompt;
    clientPrompt.value = prompt;
    $('#client-setup-docs').href = docs;
    clientDialog.showModal();
    if (prompt) {
      clientPrompt.focus();
      clientPrompt.select();
    }
  }

  $$('[data-client-setup]').forEach((link) => {
    link.addEventListener('click', (event) => {
      if (!clientDialog.showModal || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
      event.preventDefault();
      const name = link.dataset.clientSetup;
      openClientDialog(name, `${clientSteps[name]} Replace the example host with your own.`, link.href);
    });
  });

  $$('[data-client-copy]').forEach((button) => {
    let resetLabel;
    button.addEventListener('click', async () => {
      const name = button.dataset.clientCopy;
      const prompt = `Help me connect ${name} to my Super Planet server over MCP. Ask for my HTTPS /mcp endpoint, then guide me through adding a server named super-planet with Streamable HTTP and my deployment’s configured authentication. Follow ${promptGuides[name]}. After I authorize the client, verify the connection by listing the available MCP tools and show me how to ask “How was my day?” with read-only access.`;
      try {
        await navigator.clipboard.writeText(prompt);
        $('.client-status').textContent = `${name} setup prompt copied.`;
        button.textContent = 'Copied';
        clearTimeout(resetLabel);
        resetLabel = setTimeout(() => { button.textContent = 'Copy prompt'; }, 1800);
      } catch {
        openClientDialog(name, 'Copy this prompt and paste it into your agent.', promptGuides[name], prompt);
      }
    });
  });

  /* =================== MOTION =================== */
  const init = () => {
    if (reduce) {
      $$('[data-hero-fade]').forEach((e) => e.style.opacity = 1);
      showStage(0);
      const syncStaticScene = () => {
        Object.assign(window.LUMEN.S, scrollState, { intro: 1 });
        window.LUMEN.setActive(glSections.size > 0);
      };
      window.LUMEN ? syncStaticScene() : addEventListener('lumen:ready', syncStaticScene, { once: true });
      return;
    }

    /* Hero entrance */
    /**
     * Cinematic hero entrance choreography:
     * Deconstructs display headline into line-masked word spans with rotational rise easing,
     * staggered blur-removal on supporting copy, and initiation of WebGL core spin-up.
     */
    const h1 = $('.hero h1');
    SplitText.create(h1, {
      type: 'words,lines', mask: 'lines', autoSplit: true,
      onSplit(self) {
        return gsap.from(self.words, { yPercent: 115, rotate: 4, opacity: 0, duration: 1.25, ease: 'expo.out', stagger: 0.075, delay: 0.25 });
      },
    });
    gsap.fromTo('[data-hero-fade]', { y: 26, opacity: 0, filter: 'blur(6px)' },
      { y: 0, opacity: 1, filter: 'blur(0px)', duration: 1.1, ease: 'power3.out', stagger: 0.09, delay: 0.55, clearProps: 'filter' });
    gsap.from('.nav', { y: -30, opacity: 0, duration: 1, ease: 'power3.out', delay: 0.2 });
    const startIntro = () => {
      Object.assign(window.LUMEN.S, scrollState);
      window.LUMEN.intro();
    };
    window.LUMEN ? startIntro() : addEventListener('lumen:ready', startIntro, { once: true });

    /* Hero content parallax out */
    gsap.to('.hero-copy', { yPercent: -18, opacity: 0.0, ease: 'none', scrollTrigger: { trigger: '.hero', start: 'top top', end: 'bottom 15%', scrub: true } });

    /* 3D choreography: write scroll progress into the scene */
    const bindSceneProgress = (key, options) => {
      const sync = (tracker) => setS(key, tracker.progress);
      sync(ScrollTrigger.create({ ...options, onUpdate: sync, onRefresh: sync }));
    };
    bindSceneProgress('hero', { trigger: '.hero', start: 'top top', endTrigger: '.morph', end: 'top top', scrub: true });
    bindSceneProgress('morphIn', { trigger: '.morph', start: 'top bottom', end: 'top top' });
    bindSceneProgress('cta', { trigger: '#cta', start: 'top bottom', end: 'top 15%' });

    /* Pinned morph: halo -> globe -> timeline with holds between */
    /**
     * Piecewise progression curve for pinned 3D section:
     * Holds each stage pose between transitions across 3.2 viewports of scroll depth.
     */
    const map = (p) => {
      // hold 0 | travel to 1 | hold 1 | travel to 2 | hold 2
      if (p < 0.14) return 0;
      if (p < 0.42) return (p - 0.14) / 0.28;
      if (p < 0.58) return 1;
      if (p < 0.86) return 1 + (p - 0.58) / 0.28;
      return 2;
    };
    const syncStage = (tracker) => {
      const m = map(tracker.progress);
      setS('morph', m);
      railBar.style.transform = `scaleX(${tracker.progress})`;
      showStage(m < 0.5 ? 0 : m < 1.5 ? 1 : 2);
    };
    const storyTracker = ScrollTrigger.create({
      trigger: '.morph', start: 'top top', end: () => '+=' + innerHeight * 3.2, pin: true, scrub: true,
      onUpdate: syncStage, onRefresh: syncStage,
    });
    syncStage(storyTracker);

    /* Section headings: line mask rise */
    $$('[data-split]').forEach((el) => SplitText.create(el, {
      type: 'lines', mask: 'lines', autoSplit: true,
      onSplit(self) {
        return gsap.from(self.lines, { yPercent: 105, duration: 1.15, ease: 'expo.out', stagger: 0.1, scrollTrigger: { trigger: el, start: 'top 86%' } });
      },
    }));
    $$('[data-reveal-one]').forEach((el) => gsap.from(el, { y: 24, opacity: 0, duration: 1, ease: 'power3.out', delay: 0.15, scrollTrigger: { trigger: el, start: 'top 88%' } }));
    $$('[data-reveal]').forEach((g) => gsap.fromTo(g.children, { y: 50, opacity: 0 }, { y: 0, opacity: 1, duration: 1, ease: 'power3.out', stagger: 0.08, clearProps: 'transform,opacity', scrollTrigger: { trigger: g, start: 'top 84%' } }));
    gsap.from('.logos', { opacity: 0, y: 20, duration: 1.2, ease: 'power3.out', delay: 1.2 });

    /* CTA headline grows slightly as the core rises */
    gsap.fromTo('#cta-title', { scale: 0.92 }, { scale: 1, ease: 'none', scrollTrigger: { trigger: '#cta', start: 'top bottom', end: 'top 20%', scrub: true } });

    /* Footer wordmark rises */
    /**
     * Massive footer brand wordmark entrance:
     * Scrubs upward parallax translation from 40% vertical offset to flush alignment
     * as the footer landmark scrolls into view.
     */
    gsap.from('.wordmark', { yPercent: 40, opacity: 0, ease: 'none', scrollTrigger: { trigger: '.footer', start: 'top bottom', end: 'bottom bottom', scrub: true } });

    // Global layout recalculation: guarantees pinpoint ScrollTrigger marker accuracy once web fonts and images fully settle
    addEventListener('load', () => ScrollTrigger.refresh());
  };

  document.fonts.ready.then(init);
})();
