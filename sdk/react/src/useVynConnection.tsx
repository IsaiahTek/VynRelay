import { useState, useEffect } from 'react';
import { useVynClient } from './index.js';

export function useVynConnection() {
  const client = useVynClient();
  const [isConnected, setIsConnected] = useState(client.isConnected);

  useEffect(() => {
    // Listen for connection changes
    const unsubscribe = client.onConnectionChange(setIsConnected);
    
    // In case the connection state changed before the effect ran
    if (client.isConnected !== isConnected) {
      setIsConnected(client.isConnected);
    }

    return unsubscribe;
  }, [client, isConnected]);

  return isConnected;
}
