import { describe, expect, it } from 'vitest';
import { extractBms } from '../src/processors/bms.extractor.js';

describe('extractBms', () => {
  it('extracts counter queue length and status pairs', () => {
    const x = extractBms({
      TwoGoodQ: 0,
      TandoorQ: 3,
      TwoGoodT: 'Ready to Serve',
      TandoorT: 'Preparing',
    });
    expect(x).toEqual({
      counters: [
        { counter: 'TwoGood', queueCount: 0, status: 'Ready to Serve' },
        { counter: 'Tandoor', queueCount: 3, status: 'Preparing' },
      ],
      totalOccupancy: null,
      entrances: [],
    });
  });

  it('extracts total occupancy and per-entrance in/out counts', () => {
    const x = extractBms({
      Total_Occupancy: 216,
      CafeteriaEntry1_in: 3318,
      CafeteriaEntry1_out: 2498,
      CafeteriaEntry2_in: 914,
      CafeteriaEntry2_out: 836,
      timestamp: '2026-10-06 17:25:41',
    });
    expect(x?.counters).toEqual([]);
    expect(x?.totalOccupancy).toBe(216);
    expect(x?.entrances).toEqual([
      { entrance: 'CafeteriaEntry1', countIn: 3318, countOut: 2498 },
      { entrance: 'CafeteriaEntry2', countIn: 914, countOut: 836 },
    ]);
  });

  it('ignores payloads of other shapes', () => {
    expect(extractBms({ temperature: 21.5, humidity: 40 })).toBeNull();
    expect(extractBms({ statusQ: 1 })).toBeNull(); // no matching "statusT"
    expect(extractBms({ login_in: 3 })).toBeNull(); // lone *_in without occupancy context
    expect(extractBms([1, 2])).toBeNull();
    expect(extractBms(null)).toBeNull();
  });
});
