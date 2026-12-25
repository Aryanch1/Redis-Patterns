import { RedisLike } from "../client";

export interface LeaderboardEntry {
  /** 1-based rank, 1 is the highest score. */
  rank: number;
  member: string;
  score: number;
}

/**
 * Leaderboard on a sorted set: members are players, scores are points.
 * Redis keeps the set ordered, so top-N, rank-of and "players around me"
 * are all logarithmic reads instead of sorting a table per request.
 * Ties break lexicographically by member, matching Redis.
 */
export class Leaderboard {
  private readonly key: string;

  constructor(
    private readonly client: RedisLike,
    name: string,
  ) {
    this.key = `leaderboard:${name}`;
  }

  /** Add points (negative to subtract). Returns the new score. */
  async addScore(member: string, delta: number): Promise<number> {
    return this.client.zincrby(this.key, delta, member);
  }

  /** Set an absolute score. */
  async setScore(member: string, score: number): Promise<void> {
    await this.client.zadd(this.key, [{ member, score }]);
  }

  async scoreOf(member: string): Promise<number | null> {
    return this.client.zscore(this.key, member);
  }

  /** 1-based rank, or null when the member is not on the board. */
  async rankOf(member: string): Promise<number | null> {
    const rank = await this.client.zrevrank(this.key, member);
    return rank === null ? null : rank + 1;
  }

  /** Highest `n` entries, best first. */
  async top(n: number): Promise<LeaderboardEntry[]> {
    const rows = await this.client.zrange(this.key, 0, n - 1, { rev: true });
    return rows.map((row, i) => ({ rank: i + 1, member: row.member, score: row.score }));
  }

  /**
   * The member plus up to `radius` neighbours above and below, the
   * "you are here" slice a game UI shows. Empty when member is absent.
   */
  async around(member: string, radius: number): Promise<LeaderboardEntry[]> {
    const rank = await this.client.zrevrank(this.key, member);
    if (rank === null) return [];
    const start = Math.max(0, rank - radius);
    const rows = await this.client.zrange(this.key, start, rank + radius, { rev: true });
    return rows.map((row, i) => ({
      rank: start + i + 1,
      member: row.member,
      score: row.score,
    }));
  }

  /** Share of players this member is ahead of, 0-100. Null when absent. */
  async percentileOf(member: string): Promise<number | null> {
    const [rank, size] = await Promise.all([this.rankOf(member), this.size()]);
    if (rank === null || size === 0) return null;
    if (size === 1) return 100;
    return Math.round(((size - rank) / (size - 1)) * 100);
  }

  async remove(member: string): Promise<boolean> {
    return (await this.client.zrem(this.key, member)) > 0;
  }

  async size(): Promise<number> {
    return this.client.zcard(this.key);
  }
}
