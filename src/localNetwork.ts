import dgram from 'dgram';
import os from 'os';

export interface LocalInterface {
  name: string
  address: string
  netmask: string
}

// TEST-NET-1 (RFC 5737). Only used for a routing-table lookup: connect() on a UDP socket sends no packets.
const ROUTE_PROBE_ADDRESS = '192.0.2.1';

// Local IPv4 address the OS would use for the default route.
function findDefaultRouteAddress(): Promise<string> {
  return new Promise((resolve, reject) => {
    const socket = dgram.createSocket('udp4');
    socket.on('error', error => {
      socket.close();
      reject(error);
    });
    socket.connect(9, ROUTE_PROBE_ADDRESS, () => {
      const { address } = socket.address();
      socket.close();
      resolve(address);
    });
  });
}

export async function getActiveInterface(): Promise<LocalInterface> {
  const address = await findDefaultRouteAddress();
  for (const [name, infos] of Object.entries(os.networkInterfaces())) {
    const match = infos?.find(info => info.family === 'IPv4' && info.address === address);
    if (match) {
      return { name, address, netmask: match.netmask };
    }
  }
  throw new Error(`no network interface has the default-route address ${address}`);
}
