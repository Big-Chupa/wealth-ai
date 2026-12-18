const symbols: Record<string, string> = {
  grid: '▦', activity: '⌁', list: '☷', server: '▤',
  shield: '◇', send: '➤', clock: '◷', 'bar-chart-2': '▥',
  'arrow-up': '↑', 'arrow-down': '↓',
};

export function Icon({ name, size, color }: { name: string; size: number; color: string }) {
  return <span className="icon" aria-hidden="true" style={{ fontSize: size, color }}>{symbols[name]}</span>;
}
