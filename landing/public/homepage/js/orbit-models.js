import * as THREE from 'three';
import { RoundedBoxGeometry } from 'three/addons/geometries/RoundedBoxGeometry.js';

const loader = new THREE.TextureLoader();
const orbitAssets = new URL('../assets/orbit/', import.meta.url);
const tileShell = new THREE.MeshStandardMaterial({ color: '#67717e', metalness: 0.25, roughness: 0.74, envMapIntensity: 0.5 });
const tileBacking = new THREE.MeshStandardMaterial({ color: '#16191f', roughness: 0.82 });
const lightBacking = new THREE.MeshBasicMaterial({ color: '#dce2ec' });
const apps = {
  calendar: ['Google Calendar', 'google-calendar.png'],
  googleHome: ['Google Home', 'google-home.png'],
  smartThings: ['SmartThings', 'smartthings.png'],
  spotify: ['Spotify', 'spotify.jpeg'],
  youtube: ['YouTube', 'youtube.png'],
  netflix: ['Netflix', 'netflix.png'],
  twitch: ['Twitch', 'twitch.png'],
};

function artwork(filename, width, height, crop) {
  const texture = loader.load(new URL(filename, orbitAssets).href);
  texture.colorSpace = THREE.SRGBColorSpace;
  texture.anisotropy = 4;
  if (crop) {
    const [left, top, right, bottom] = crop;
    texture.offset.set(left, 1 - bottom);
    texture.repeat.set(right - left, bottom - top);
  }
  const material = new THREE.MeshBasicMaterial({
    map: texture,
    // Keep even white pixels below the bloom threshold and blend thin edges as they move.
    color: new THREE.Color().setScalar(0.74),
    transparent: true,
    alphaTest: 0.04,
  });
  const face = new THREE.Mesh(new THREE.PlaneGeometry(width, height), material);
  face.renderOrder = -1; // Let the enclosing glass composite over the artwork.
  return face;
}

function appTile([name, filename], useLightBacking = false) {
  const model = new THREE.Group();
  model.name = name;
  const shell = new THREE.Mesh(new RoundedBoxGeometry(0.5, 0.5, 0.077, 2, 0.035), tileShell);
  const backing = new THREE.Mesh(new RoundedBoxGeometry(0.481, 0.481, 0.035, 2, 0.017), useLightBacking ? lightBacking : tileBacking);
  backing.position.z = 0.032;
  const faceSize = useLightBacking ? 0.39 : 0.475;
  const face = artwork(filename, faceSize, faceSize);
  face.position.z = 0.052;
  model.add(shell, backing, face);
  return model;
}

function galaxyWatch() {
  const model = new THREE.Group();
  model.name = 'Galaxy Watch8';
  // Sample the official cutout without the transparent margin in Samsung's gallery file.
  const product = artwork('galaxy-watch8.png', 0.35, 0.402, [279 / 802, 165 / 615, 526 / 802, 449 / 615]);
  product.position.y = 0.04;
  const wordmark = artwork('galaxy-watch8-wordmark.svg', 0.31, 0.087);
  wordmark.position.y = -0.21;
  model.add(product, wordmark);
  return model;
}

function smartThingsStation() {
  const model = new THREE.Group();
  model.name = 'SmartThings Station';
  const product = artwork('smartthings-station.png', 0.51, 0.325, [30 / 802, 69 / 615, 772 / 802, 546 / 615]);
  const badge = artwork(apps.smartThings[1], 0.19, 0.19);
  badge.position.set(0, 0.032, 0.012);
  model.add(product, badge);
  return model;
}

export function attachTubeModels(glassRing, clientCards) {
  const sources = [
    appTile(apps.calendar),
    galaxyWatch(),
    appTile(apps.spotify),
    appTile(apps.googleHome),
    appTile(apps.youtube),
    smartThingsStation(),
    appTile(apps.netflix),
    appTile(apps.smartThings),
    appTile(apps.twitch),
  ];
  const clients = Array.from(clientCards, (card) => {
    const image = card.querySelector('img');
    return appTile([card.querySelector('b').textContent, image.src], image.dataset.tubeBackdrop === 'light');
  });
  return { sources: attachTrack(glassRing, sources), clients: attachTrack(glassRing, clients) };
}

function attachTrack(glassRing, models) {
  const { radius, tube } = glassRing.geometry.parameters;
  const track = new THREE.Group();
  track.visible = false;
  glassRing.add(track);
  const mounts = models.map((model, index) => {
    const angle = 0.32 + index * Math.PI * 2 / models.length;
    const mount = new THREE.Group();
    mount.position.set(radius * Math.cos(angle), radius * Math.sin(angle), 0);

    // A centered bounding sphere keeps the entire model within the bore at any tilt.
    const bounds = new THREE.Box3().setFromObject(model).getBoundingSphere(new THREE.Sphere());
    model.position.copy(bounds.center).negate();
    const fit = (tube * 0.94) / bounds.radius;
    mount.add(model);
    track.add(mount);
    return { mount, fit, angle };
  });

  return { track, mounts, spacing: 2 * Math.PI / Math.max(1, mounts.length) };
}
