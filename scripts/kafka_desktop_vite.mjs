import { spawn } from 'node:child_process';
import process from 'node:process';

process.title = 'kafka_desktop_vite';

const env = {
  ...process.env,
  // Keep dev server memory bounded; bump if you see OOM during dev.
  NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ''} --max-old-space-size=200`.trim()
};

const child = spawn(
  process.platform === 'win32' ? 'npm.cmd' : 'npm',
  ['--prefix', 'ui', 'run', 'dev', '--', '--port', '15173', '--strictPort', '--logLevel', 'warn'],
  { stdio: 'inherit', env }
);

child.on('exit', (code) => process.exit(code ?? 0));
