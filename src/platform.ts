import { API, DynamicPlatformPlugin, Logger, PlatformAccessory, PlatformConfig, Service, Characteristic } from 'homebridge';
import { bindNodeCallback, of, partition, from, concat, EMPTY } from 'rxjs';
import { tap, mergeMap, filter, share, map, distinct, catchError } from 'rxjs/operators';
import ping from 'ping';
import calculateNetwork from 'network-calculator';
import { getIPRange } from 'get-ip-range';
import arp from 'node-arp';

import { PLATFORM_NAME, PLUGIN_NAME } from './settings';
import { ModernFormsPlatformAccessory } from './platformAccessory';
import { getActiveInterface } from './localNetwork';
import {ResponsePayload} from './types';
import axios from 'axios';
import mqtt, {MqttClient} from 'mqtt';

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


  configureAccessory(accessory: PlatformAccessory) {
    this.log.info('Loading accessory from cache:', accessory.displayName);
    this.accessories.push(accessory);
  }

  async discoverDevices() {
    this.log.info('Looking for Modern Forms devices on network');

    const getMAC = bindNodeCallback(arp.getMAC.bind(arp));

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
