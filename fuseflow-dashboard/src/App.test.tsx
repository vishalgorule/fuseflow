import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import App from './App';

describe('App', () => {
  it('shows the dashboard title on the login page', async () => {
    render(<App />);

    expect(await screen.findByRole('heading', { name: 'FuseFlow Dashboard' })).toBeInTheDocument();
  });
});
