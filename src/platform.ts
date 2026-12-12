import { API, DynamicPlatformPlugin, Logger, PlatformAccessory, PlatformConfig, Service, Characteristic } from 'homebridge';
import network from 'network';
import { bindNodeCallback, of, partition, from, concat, defer, timer, EMPTY, Observable } from 'rxjs';
import { tap, mergeMap, filter, share, map, distinct, catchError, retry } from 'rxjs/operators';
import ping from 'ping';
import calculateNetwork from 'network-calculator';
import { getIPRange } from 'get-ip-range';
import arp from 'node-arp';

import { PLATFORM_NAME, PLUGIN_NAME } from './settings';
import { ModernFormsPlatformAccessory } from './platformAccessory';
import {ResponsePayload, StaticPayload} from './types';
import axios from 'axios';
import mqtt, {MqttClient} from 'mqtt';

interface FanConfig {

  ip: string
  name?: string
  light?: boolean
  switch?: string

}

// HomeKit names must start and end with a letter or number; strip anything HAP-NodeJS would warn about.
// Underscores are replaced too, since older HAP-NodeJS versions reject them.
export function toHomeKitName(value: string): string {
  return value
    .replace(/[^\p{L}\p{N}\p{Zs}\u2019'&!.:;()/,-]/gu, ' ')
    .replace(/^[^\p{L}\p{N}]+|[^\p{L}\p{N}]+$/gu, '')
    .replace(/\s+/g, ' ');
}

const REQUEST_TIMEOUT_MS = 5000;
const OFFLINE_RETRY_SECONDS = 30;

interface Config extends PlatformConfig {
  autoDiscover?: boolean
  fans?: Array<FanConfig>
}

export class ModernFormsPlatform implements DynamicPlatformPlugin {
  public readonly Service: typeof Service;
  public readonly Characteristic: typeof Characteristic;
  public readonly accessories: PlatformAccessory[] = [];
  public readonly mqtt!: MqttClient;
  private readonly handledUUIDs = new Set<string>();

  constructor(
    public readonly log: Logger,
    public readonly config: Config,
    public readonly api: API,
  ) {
    this.Service = this.api.hap.Service;
    this.Characteristic = this.api.hap.Characteristic;
    this.log.debug('Finished initializing platform:', this.config.name);

    if (this.config.mqttUrl) {
      this.mqtt = mqtt.connect(this.config.mqttUrl);
    }

    this.api.on('didFinishLaunching', () => {
      this.log.debug('Executed didFinishLaunching callback');
      this.discoverDevices();
    });
  }

  async ping(ip: string) {
    return axios
      .post<ResponsePayload>(`http://${ip}/mf`, {queryDynamicShadowData: 1}, {timeout: REQUEST_TIMEOUT_MS})
      .then(res => res.data);
  }

  // A fan that is offline at startup is retried until it answers, instead of being dropped until the next restart.
  findClientId(ip: string): Observable<string> {
    return defer(() => this.ping(ip)).pipe(
      map(res => res.clientId),
      retry({
        delay: (error, retryCount) => {
          if (retryCount === 1) {
            this.log.warn(`No response from fan at ${ip} (${error.message}); retrying every ${OFFLINE_RETRY_SECONDS}s`);
          }
          return timer(OFFLINE_RETRY_SECONDS * 1000);
        },
      }),
    );
  }

  async fetchDeviceName(ip: string): Promise<string | null> {
    return axios
      .post<StaticPayload>(`http://${ip}/mf`, {queryStaticShadowData: 1}, {timeout: REQUEST_TIMEOUT_MS})
      .then(res => typeof res.data.deviceName === 'string' ? res.data.deviceName : null)
      .catch(error => {
        this.log.debug(`Could not read device name from ${ip}: ${error.message}`);
        return null;
      });
  }

  async resolveName(fan: FanConfig, clientId: string): Promise<string> {
    const candidates = [fan.name, await this.fetchDeviceName(fan.ip), clientId];
    for (const candidate of candidates) {
      const name = typeof candidate === 'string' ? toHomeKitName(candidate) : '';
      if (name) {
        return name;
      }
    }
    return clientId;
  }

  configureAccessory(accessory: PlatformAccessory) {
    this.log.info('Loading accessory from cache:', accessory.displayName);
    this.accessories.push(accessory);
  }

  async discoverDevices() {
    this.log.info('Looking for Modern Forms devices on network');

    const getActiveInterface = bindNodeCallback(network.get_active_interface);
    const getMAC = bindNodeCallback(arp.getMAC.bind(arp));

    const cachedFansAddresses$ = from(this.accessories ?? []).pipe(
      map(accessory => accessory.context.device),
      tap(fan => this.log.debug('Found potential IP address from cached devices:', fan.ip)),
    );

    const configFansAddresses$ = from(this.config.fans ?? []).pipe(
      tap(fan => this.log.debug('Found potential IP address from config:', fan.ip)),
    );

    const networkFansAddresses$ = of(this.config.autoDiscover).pipe(
      mergeMap(autoDiscover => autoDiscover === false ? EMPTY : getActiveInterface()),
      tap(() => this.log.debug('Searching network for Modern Forms fans')),
      map(int => calculateNetwork(int.ip_address ?? '192.168.0.1', int.netmask ?? '255.255.255.0')),
      map(network => network.network + '/' + network.bitmask),
      mergeMap(subnet => getIPRange(subnet)),
      mergeMap(ip => ping.promise.probe(ip).then(res => res.alive ? ip : null).catch(() => null)),
      filter((ip): ip is string => ip !== null),
      mergeMap(ip => getMAC(ip).pipe(
        map(([mac]) => mac?.toUpperCase() ?? ''),
        filter(mac => mac.startsWith('C8:93:46')),
        map(() => ({ ip: ip, light: true })),
        catchError(() => EMPTY),
      )),
      tap(fan => this.log.debug('Found potential IP address from network and filtering by MAC vendor:', fan.ip)),
    );

    // Config first so its settings win over stale cached ones for the same IP.
    const devices$ = concat(configFansAddresses$, cachedFansAddresses$, networkFansAddresses$).pipe(
      distinct(fan => fan.ip),
      mergeMap(fan => this.findClientId(fan.ip).pipe(
        tap(clientId => this.log.info(`Found device at ${fan.ip} with client ID of ${clientId}`)),
        mergeMap(async clientId => {
          const uuid = this.api.hap.uuid.generate(clientId);
          const existingAccessory = this.accessories.find(accessory => accessory.UUID === uuid);
          const displayName = await this.resolveName(fan, clientId);
          return { fan, clientId, uuid, existingAccessory, displayName };
        }),
      )),
      share(),
    );

    // An accessory can be reached through more than one IP (e.g. a stale cached IP and a new config IP).
    const uniqueDevices$ = devices$.pipe(
      filter(({ uuid }) => {
        if (this.handledUUIDs.has(uuid)) {
          return false;
        }
        this.handledUUIDs.add(uuid);
        return true;
      }),
      share(),
    );

    const [newDevices$, existingDevices$] = partition(
      uniqueDevices$,
      device => !device.existingAccessory,
    );

    newDevices$.subscribe({
      next: ({ uuid, fan, clientId, displayName }) => {
        this.log.info(`Adding new accessory: ${clientId} as "${displayName}"`);
        const accessory = new this.api.platformAccessory(displayName, uuid);
        accessory.context.device = { uuid, ip: fan.ip, name: fan.name, light: fan.light, switch: fan.switch, clientId, displayName };
        new ModernFormsPlatformAccessory(this, accessory);
        this.api.registerPlatformAccessories(PLUGIN_NAME, PLATFORM_NAME, [accessory]);
      },
      error: (err) => this.log.error('Error during device discovery:', err),
    });

    existingDevices$.subscribe({
      next: ({ uuid, fan, clientId, existingAccessory, displayName }) => {
        this.log.info(`Restoring existing accessory from cache: ${clientId} as "${displayName}"`);
        existingAccessory!.context.device = {
          uuid, ip: fan.ip, name: fan.name, light: fan.light, switch: fan.switch, clientId, displayName,
        };
        if (existingAccessory!.displayName !== displayName) {
          existingAccessory!.updateDisplayName(displayName);
          this.api.updatePlatformAccessories([existingAccessory!]);
        }
        new ModernFormsPlatformAccessory(this, existingAccessory!);
      },
      error: (err) => this.log.error('Error during device discovery:', err),
    });
  }
}
