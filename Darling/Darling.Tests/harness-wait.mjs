/* Waits for n turns of the timers. An idle event loop on Windows waits a 15.6 ms clock tick for a 0 ms timer, so this keeps the loop
   busy until each timer fires. */
const turn = () => new Promise((r) => {
  let fired = false;
  setTimeout(() => { fired = true; r(); }, 0);
  const spin = () => { if (!fired) setImmediate(spin); };
  spin();
});

export const turns = async (n) => { for (let i = 0; i < n; i++) await turn(); };

/* A download revokes its object URL 10 s later. That timer must not keep the process alive once the scenarios have ended. */
export const letLongTimersGo = () => {
  const real = globalThis.setTimeout;
  globalThis.setTimeout = (fn, ms, ...args) => {
    const timer = real(fn, ms, ...args);
    if (ms >= 10000) timer.unref();
    return timer;
  };
};
