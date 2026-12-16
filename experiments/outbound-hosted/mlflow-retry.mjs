// Local fixture policy. Times and delays are whole seconds.
const maxDelay = 60;
const httpDate = /^(Mon|Tue|Wed|Thu|Fri|Sat|Sun), \d{2} (Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) \d{4} \d{2}:\d{2}:\d{2} GMT$/;

export function retryDelay({attempts,status,retryAfter,now,random}) {
  if (!Number.isSafeInteger(attempts) || attempts < 1 || !Number.isSafeInteger(now) ||
      !Number.isSafeInteger(status) || typeof random !== 'function') throw TypeError('invalid retry input');
  const value = random();
  if (!Number.isFinite(value) || value < 0 || value >= 1) throw TypeError('invalid random value');
  const base = Math.min(maxDelay,2 ** Math.min(attempts,5));
  const withJitter = Math.min(maxDelay,base + Math.floor(value * (Math.floor(base/2)+1)));
  let requested = 0;
  if ((status === 429 || (status >= 500 && status <= 599)) && typeof retryAfter === 'string') {
    const header = retryAfter.trim();
    if (/^\d+$/.test(header)) requested = Math.min(maxDelay,Number(header));
    else if (httpDate.test(header)) {
      const parsed = Date.parse(header);
      if (Number.isFinite(parsed) && new Date(parsed).toUTCString() === header) requested = Math.max(0,Math.min(maxDelay,Math.ceil(parsed/1000-now)));
    }
  }
  return Math.max(withJitter,requested);
}
