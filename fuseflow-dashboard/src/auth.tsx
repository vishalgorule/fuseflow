import { createContext, useCallback, useContext, useEffect, useMemo, useState } from 'react';
import type { ReactNode } from 'react';
import { fetchMe, login as apiLogin, logout as apiLogout, restoreSession, setSessionExpiredHandler } from './api/client';
import type { MeView } from './api/types';
import { navigate } from './router';
import { hasRole } from './utils';

interface AuthContextValue {
  user: MeView | null;
  ready: boolean;
  login: (username: string, password: string) => Promise<MeView>;
  logout: () => Promise<void>;
  canWrite: boolean;
  isAdmin: boolean;
}

const AuthContext = createContext<AuthContextValue | null>(null);

export function AuthProvider({ children }: { children: ReactNode }) {
  const [user, setUser] = useState<MeView | null>(null);
  const [ready, setReady] = useState(false);

  useEffect(() => {
    let active = true;
    setSessionExpiredHandler(() => {
      if (active) {
        setUser(null);
        navigate('/login?expired=1', true);
      }
    });
    const restore = async () => {
      try {
        const me = await restoreSession();
        if (active && me) {
          setUser(me);
        }
      } catch {
        // No valid refresh cookie. Stay on the login page.
      } finally {
        if (active) {
          setReady(true);
        }
      }
    };
    void restore();
    return () => {
      active = false;
      setSessionExpiredHandler(null);
    };
  }, []);

  const login = useCallback(async (username: string, password: string) => {
    await apiLogin(username, password);
    const me = await fetchMe();
    setUser(me);
    return me;
  }, []);

  const logout = useCallback(async () => {
    try {
      await apiLogout();
    } finally {
      setUser(null);
      navigate('/login', true);
    }
  }, []);

  const value = useMemo<AuthContextValue>(
    () => ({
      user,
      ready,
      login,
      logout,
      canWrite: hasRole(user?.role, 'operator'),
      isAdmin: user?.role === 'admin',
    }),
    [user, ready, login, logout],
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth(): AuthContextValue {
  const context = useContext(AuthContext);
  if (!context) {
    throw new Error('useAuth must be used inside AuthProvider.');
  }
  return context;
}
