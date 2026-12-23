'use strict';

// 令牌桶限流，每个 key 独立桶。算法与 Java TokenBucketRateLimiter、Go 与 Python 实现一致：
// 记录上次补充时间与当前令牌数，tryAcquire 时按时间差补充令牌（不超过容量）再扣减。

class TokenBucketRateLimiter {
  constructor(capacity, refillPerSec) {
    if (!(capacity >= 1)) throw new RangeError('rate limiter capacity must be at least 1');
    if (!(refillPerSec > 0)) throw new RangeError('rate limiter refill rate must be positive');
    this.capacity = capacity;
    this.refillPerSec = refillPerSec;
    this._buckets = new Map();
  }

  tryAcquire(key, permits = 1) {
    if (!(permits >= 0)) throw new RangeError('rate limiter permits must not be negative');
    const bucket = this._bucketOf(key);
    this._refill(bucket);
    if (bucket.tokens < permits) return false;
    bucket.tokens -= permits;
    return true;
  }

  tokens(key) {
    const bucket = this._bucketOf(key);
    this._refill(bucket);
    return bucket.tokens;
  }

  _bucketOf(key) {
    let bucket = this._buckets.get(key);
    if (!bucket) {
      bucket = { tokens: this.capacity, lastRefill: now() };
      this._buckets.set(key, bucket);
    }
    return bucket;
  }

  _refill(bucket) {
    const at = now();
    const elapsed = at - bucket.lastRefill;
    if (elapsed <= 0) return;
    const added = Math.floor(elapsed * this.refillPerSec);
    if (added <= 0) return;
    bucket.lastRefill = at;
    bucket.tokens = Math.min(this.capacity, bucket.tokens + added);
  }
}

function now() {
  return Number(process.hrtime.bigint()) / 1e9;
}

module.exports = { TokenBucketRateLimiter };
