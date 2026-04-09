import {ChangeDetectionStrategy, Component} from '@angular/core';
import {RouterOutlet} from '@angular/router';
import {ZnsModelComponent} from './zns-model';

@Component({
  changeDetection: ChangeDetectionStrategy.OnPush,
  selector: 'app-root',
  imports: [RouterOutlet, ZnsModelComponent],
  templateUrl: './app.html',
  styleUrl: './app.css',
})
export class App {}
