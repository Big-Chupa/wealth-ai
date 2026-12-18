const symbols: Record<string, number> = {
  "grid": 61821,
  "activity": 61696,
  "list": 61841,
  "server": 61906,
  "shield": 61910,
  "send": 61905,
  "clock": 61753,
  "bar-chart-2": 61723,
  "arrow-up": 61716,
  "arrow-down": 61708
};

export function Icon({ name, size, color }: { name: string; size: number; color: string }) {
  return <span className="icon" aria-hidden="true" style={{ fontSize: size, color }}>{String.fromCodePoint(symbols[name] ?? symbols.activity)}</span>;
}
