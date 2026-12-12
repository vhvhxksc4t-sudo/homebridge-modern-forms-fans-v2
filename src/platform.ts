import { API, DynamicPlatformPlugin, Logger, PlatformAccessory, PlatformConfig, Service, Characteristic } from 'homebridge';
import { of, partition, from, concat, EMPTY } from 'rxjs';
import { tap, mergeMap, filter, share, map, distinct, catchError } from 'rxjs/operators';
import calculateNetwork from 'network-calculator';
import { getIPRange } from 'get-ip-range';

import { PLATFORM_NAME, PLUGIN_NAME } from './settings';
import { ModernFormsPlatformAccessory } from './platformAccessory';
import { getActiveInterface } from './localNetwork';
import {ResponsePayload} from './types';
import axios from 'axios';
import mqtt, {MqttClient} from 'mqtt';

const SCAN_TIMEOUT_MS = 2000;
const SCAN_CONCURRENCY = 32;

// A Modern Forms state reply. Checked by shape rather than MAC vendor, since fans ship with several Wi-Fi module vendors.
function looksLikeFanState(data: unknown): boolean {
  return typeof data === 'object' && data !== null
    && 'clientId' in data && typeof data.clientId === 'string'
    && 'fanOn' in data && typeof data.fanOn === 'boolean';
}

interface FanConfig {

  ip: string
  light?: boolean
  switch?: string

}

interface Config extends PlatformConfig {
  autoDiscover?: boolean
  fans?: Array<FanConfig>
}

export class ModernFormsPlatform implements DynamicPlatformPlugin {
  public readonly Service: typeof Service;
  public readonly Characteristic: typeof Characteristic;
  public readonly accessories: PlatformAccessory[] = [];
  public readonly mqtt!: MqttClient;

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
      .post<ResponsePayload>(`http://${ip}/mf`, {queryDynamicShadowData: 1})
      .then(res => res.data);
  }

  // Most scanned addresses have no HTTP server; a failed or timed-out request means "not a fan", not an error.
  async isModernFormsFan(ip: string): Promise<boolean> {
    return axios
      .post<unknown>(`http://${ip}/mf`, {queryDynamicShadowData: 1}, {timeout: SCAN_TIMEOUT_MS})
      .then(res => looksLikeFanState(res.data))
      .catch(() => false);
  }

  configureAccessory(accessory: PlatformAccessory) {
    this.log.info('Loading accessory from cache:', accessory.displayName);
    this.accessories.push(accessory);
  }

  async discoverDevices() {
    this.log.info('Looking for Modern Forms devices on network');

    const cachedFansAddresses$ = from(this.accessories ?? []).pipe(
      map(accessory => accessory.context.device),
      tap(fan => this.log.debug('Found potential IP address from cached devices:', fan.ip)),
    );

    const configFansAddresses$ = from(this.config.fans ?? []).pipe(
      tap(fan => this.log.debug('Found potential IP address from config:', fan.ip)),
    );

    const networkFansAddresses$ = of(this.config.autoDiscover).pipe(
      mergeMap(autoDiscover => autoDiscover === false ? EMPTY : from(getActiveInterface()).pipe(
        catchError(error => {
          this.log.warn(`Auto-discovery skipped: could not determine the local network (${error.message}). Add fans by IP instead.`);
          return EMPTY;
        }),
      )),
      tap(int => this.log.debug(`Searching network for Modern Forms fans on ${int.name} (${int.address}/${int.netmask})`)),
      map(int => calculateNetwork(int.address, int.netmask)),
      map(network => network.network + '/' + network.bitmask),
      mergeMap(subnet => getIPRange(subnet)),
      mergeMap(ip => from(this.isModernFormsFan(ip)).pipe(
        filter(isFan => isFan),
        map(() => ({ ip: ip, light: true })),
      ), SCAN_CONCURRENCY),
      tap(fan => this.log.debug('Found Modern Forms fan on network:', fan.ip)),
    );

    const devices$ = concat(cachedFansAddresses$, configFansAddresses$, networkFansAddresses$).pipe(
      distinct(),
      mergeMap(fan => of(fan).pipe(
        mergeMap(fan => this.ping(fan.ip).then(res => res.clientId).catch(() => null)),
        filter((clientId): clientId is string => clientId !== null),
        tap(clientId => this.log.info(`Found device at ${fan.ip} with client ID of ${clientId}`)),
        map(clientId => {
          const uuid = this.api.hap.uuid.generate(clientId);
          const existingAccessory = this.accessories.find(accessory => accessory.UUID === uuid);
          return { fan, clientId, uuid, existingAccessory };
        }),
      )),
      share(),
    );

    const [newDevices$, existingDevices$] = partition(
      devices$,
      device => !device.existingAccessory,
    );

    newDevices$.subscribe({
      next: ({ uuid, fan, clientId }) => {
        this.log.info('Adding new accessory:', clientId);
        const accessory = new this.api.platformAccessory(clientId.replace(/_/g, ' '), uuid);
        accessory.context.device = { uuid, ip: fan.ip, light: fan.light, switch: fan.switch, clientId };
        new ModernFormsPlatformAccessory(this, accessory);
        this.api.registerPlatformAccessories(PLUGIN_NAME, PLATFORM_NAME, [accessory]);
      },
      error: (err) => this.log.error('Error during device discovery:', err),
    });

    existingDevices$.subscribe({
      next: ({ uuid, fan, clientId, existingAccessory }) => {
        this.log.info('Restoring existing accessory from cache:', clientId);
        existingAccessory!.context.device = { uuid, ip: fan.ip, light: fan.light, switch: fan.switch, clientId };
        new ModernFormsPlatformAccessory(this, existingAccessory!);
      },
      error: (err) => this.log.error('Error during device discovery:', err),
    });
  }
}
