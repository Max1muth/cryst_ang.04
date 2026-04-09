import {
  Component,
  ElementRef,
  OnDestroy,
  ViewChild,
  AfterViewInit,
  HostListener,
  ChangeDetectionStrategy
} from '@angular/core';
import * as THREE from 'three';
import { OrbitControls } from 'three/examples/jsm/controls/OrbitControls.js';

@Component({
  selector: 'app-zns-model',
  standalone: true,
  template: `
    <div class="relative w-full h-full overflow-hidden bg-slate-950">
      <div #rendererContainer class="w-full h-full"></div>
      
      <!-- Overlay UI -->
      <div class="absolute top-6 left-6 z-10 pointer-events-none">
        <h1 class="text-3xl font-bold tracking-tight text-white mb-2">ZnS Zincblende</h1>
        <p class="text-slate-400 max-w-md leading-relaxed">
          Interactive 3D model of the cubic Zinc Sulfide crystal structure. 
          Sulfur atoms (yellow) form an FCC lattice, while Zinc atoms (gray) occupy half of the tetrahedral holes.
        </p>
      </div>

      <div class="absolute bottom-6 left-6 z-10 flex flex-col gap-3">
        <div class="flex items-center gap-3 bg-slate-900/80 backdrop-blur-md p-3 rounded-xl border border-white/10">
          <div class="w-4 h-4 rounded-full bg-yellow-400 shadow-[0_0_10px_rgba(250,204,21,0.5)]"></div>
          <span class="text-sm font-medium text-slate-200">Sulfur (S²⁻)</span>
        </div>
        <div class="flex items-center gap-3 bg-slate-900/80 backdrop-blur-md p-3 rounded-xl border border-white/10">
          <div class="w-4 h-4 rounded-full bg-slate-400 shadow-[0_0_10px_rgba(148,163,184,0.5)]"></div>
          <span class="text-sm font-medium text-slate-200">Zinc (Zn²⁺)</span>
        </div>
      </div>

      <div class="absolute bottom-6 right-6 z-10 bg-slate-900/80 backdrop-blur-md p-4 rounded-xl border border-white/10 text-xs text-slate-400">
        <p>Drag to rotate • Scroll to zoom</p>
      </div>
    </div>
  `,
  styles: [`
    :host {
      display: block;
      width: 100%;
      height: 100vh;
    }
  `],
  changeDetection: ChangeDetectionStrategy.OnPush
})
export class ZnsModelComponent implements AfterViewInit, OnDestroy {
  @ViewChild('rendererContainer') rendererContainer!: ElementRef;

  private scene!: THREE.Scene;
  private camera!: THREE.PerspectiveCamera;
  private renderer!: THREE.WebGLRenderer;
  private controls!: OrbitControls;
  private animationId!: number;

  ngAfterViewInit(): void {
    this.initThree();
    this.createZnSStructure();
    this.animate();
  }

  ngOnDestroy(): void {
    if (this.animationId) {
      cancelAnimationFrame(this.animationId);
    }
    if (this.renderer) {
      this.renderer.dispose();
    }
  }

  @HostListener('window:resize')
  onWindowResize(): void {
    if (this.camera && this.renderer) {
      this.camera.aspect = window.innerWidth / window.innerHeight;
      this.camera.updateProjectionMatrix();
      this.renderer.setSize(window.innerWidth, window.innerHeight);
    }
  }

  private initThree(): void {
    this.scene = new THREE.Scene();
    this.scene.background = new THREE.Color(0x020617); // slate-950

    this.camera = new THREE.PerspectiveCamera(
      45,
      window.innerWidth / window.innerHeight,
      0.1,
      1000
    );
    this.camera.position.set(8, 6, 10);

    this.renderer = new THREE.WebGLRenderer({ antialias: true, alpha: true });
    this.renderer.setSize(window.innerWidth, window.innerHeight);
    this.renderer.setPixelRatio(window.devicePixelRatio);
    this.rendererContainer.nativeElement.appendChild(this.renderer.domElement);

    this.controls = new OrbitControls(this.camera, this.renderer.domElement);
    this.controls.enableDamping = true;
    this.controls.dampingFactor = 0.05;

    // Lights
    const ambientLight = new THREE.AmbientLight(0xffffff, 0.6);
    this.scene.add(ambientLight);

    const directionalLight = new THREE.DirectionalLight(0xffffff, 1);
    directionalLight.position.set(5, 10, 7.5);
    this.scene.add(directionalLight);

    const pointLight = new THREE.PointLight(0xffffff, 0.5);
    pointLight.position.set(-5, -5, -5);
    this.scene.add(pointLight);
  }

  private createZnSStructure(): void {
    const sulfurMaterial = new THREE.MeshStandardMaterial({
      color: 0xfacc15, // yellow-400
      roughness: 0.3,
      metalness: 0.2,
    });

    const zincMaterial = new THREE.MeshStandardMaterial({
      color: 0x94a3b8, // slate-400
      roughness: 0.4,
      metalness: 0.5,
    });

    const bondMaterial = new THREE.MeshStandardMaterial({
      color: 0x334155, // slate-700
      transparent: true,
      opacity: 0.6,
    });

    const sulfurGeometry = new THREE.SphereGeometry(0.4, 32, 32);
    const zincGeometry = new THREE.SphereGeometry(0.3, 32, 32);

    const size = 4; // Unit cell size

    // Sulfur atoms (FCC)
    const sulfurPositions = [
      // Corners
      [0, 0, 0], [1, 0, 0], [0, 1, 0], [0, 0, 1],
      [1, 1, 0], [1, 0, 1], [0, 1, 1], [1, 1, 1],
      // Face centers
      [0.5, 0.5, 0], [0.5, 0.5, 1],
      [0.5, 0, 0.5], [0.5, 1, 0.5],
      [0, 0.5, 0.5], [1, 0.5, 0.5]
    ];

    const sMeshes: THREE.Mesh[] = [];
    sulfurPositions.forEach(pos => {
      const mesh = new THREE.Mesh(sulfurGeometry, sulfurMaterial);
      mesh.position.set(pos[0] * size - size/2, pos[1] * size - size/2, pos[2] * size - size/2);
      this.scene.add(mesh);
      sMeshes.push(mesh);
    });

    // Zinc atoms (1/2 of tetrahedral holes)
    const zincPositions = [
      [0.25, 0.25, 0.25],
      [0.75, 0.75, 0.25],
      [0.75, 0.25, 0.75],
      [0.25, 0.75, 0.75]
    ];

    const znMeshes: THREE.Mesh[] = [];
    zincPositions.forEach(pos => {
      const mesh = new THREE.Mesh(zincGeometry, zincMaterial);
      mesh.position.set(pos[0] * size - size/2, pos[1] * size - size/2, pos[2] * size - size/2);
      this.scene.add(mesh);
      znMeshes.push(mesh);
    });

    // Create bonds (Zn to 4 nearest S)
    znMeshes.forEach(zn => {
      sMeshes.forEach(s => {
        const dist = zn.position.distanceTo(s.position);
        // Ideal distance in unit cell of size 1 is sqrt(3)/4 = 0.433
        // With size=4, it's 1.732. Let's use a threshold.
        if (dist < 1.8) {
          this.createBond(zn.position, s.position, bondMaterial);
        }
      });
    });

    // Unit cell outline
    const boxGeometry = new THREE.BoxGeometry(size, size, size);
    const edges = new THREE.EdgesGeometry(boxGeometry);
    const line = new THREE.LineSegments(edges, new THREE.LineBasicMaterial({ color: 0x475569, transparent: true, opacity: 0.3 }));
    this.scene.add(line);
  }

  private createBond(start: THREE.Vector3, end: THREE.Vector3, material: THREE.Material): void {
    const direction = new THREE.Vector3().subVectors(end, start);
    const length = direction.length();
    const geometry = new THREE.CylinderGeometry(0.08, 0.08, length, 8);
    const mesh = new THREE.Mesh(geometry, material);

    const orientation = new THREE.Matrix4();
    const offsetRotation = new THREE.Matrix4();

    orientation.lookAt(start, end, new THREE.Vector3(0, 1, 0));
    offsetRotation.makeRotationX(Math.PI / 2);
    orientation.multiply(offsetRotation);
    mesh.applyMatrix4(orientation);

    mesh.position.copy(start.clone().add(end).multiplyScalar(0.5));
    this.scene.add(mesh);
  }

  private animate(): void {
    this.animationId = requestAnimationFrame(() => this.animate());
    this.controls.update();
    this.renderer.render(this.scene, this.camera);
  }
}
