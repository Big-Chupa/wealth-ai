import { useEffect, useRef, useState } from 'react';

type AuthPromptProps = {
  visible: boolean;
  authenticating: boolean;
  error: string | null;
  onSubmit: (password: string) => void;
  onDismiss?: () => void;
};

export function AuthPromptModal({ visible, authenticating, error, onSubmit, onDismiss }: AuthPromptProps) {
  const modal = useRef<HTMLDialogElement>(null);
  const [password, setPassword] = useState('');

  useEffect(() => {
    const dialog = modal.current;
    if (!dialog) return;
    if (visible && !dialog.open) dialog.showModal();
    if (!visible && dialog.open) dialog.close();
  }, [visible]);

  return (
    <dialog ref={modal} className="authDialog" aria-labelledby="auth-title"
      onCancel={(event) => {
        event.preventDefault();
        if (!authenticating && onDismiss) {
          setPassword('');
          onDismiss();
        }
      }}>
      <form className="authForm" onSubmit={(event) => {
        event.preventDefault();
        if (!password || authenticating) return;
        onSubmit(password);
        setPassword('');
      }}>
        <h2 id="auth-title">Dashboard access</h2>
        <label htmlFor="dashboard-password">Viewer or operator password</label>
        <input id="dashboard-password" type="password" autoComplete="current-password"
          value={password} onChange={(event) => setPassword(event.target.value)}
          disabled={authenticating} required />
        {error && <p role="alert" className="bad">{error}</p>}
        <div className="actions">
          <button className="button buttonText" type="submit" disabled={!password || authenticating}>
            {authenticating ? 'Signing in…' : 'Sign in'}
          </button>
          {onDismiss && <button className="button buttonText" type="button" disabled={authenticating}
            onClick={() => { setPassword(''); onDismiss(); }}>Cancel</button>}
        </div>
      </form>
    </dialog>
  );
}
