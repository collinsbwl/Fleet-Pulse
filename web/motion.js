// Render one sample behind the feed, with a little headroom for batch jitter.
// The endpoints are actual GPS fixes. Never project past the last one.
class FleetMotion {
  constructor() {
    this.tracks = new Map();
  }

  update(previous, next, now) {
    const dt = next.at - previous.at;
    const track = this.tracks.get(next.id);
    if (dt <= 0 || dt > 1500 || next.at < now - 3000) {
      this.tracks.delete(next.id);
      return;
    }
    const same = previous.lon === next.lon && previous.lat === next.lat;
    if (same && !track) return;

    // Keep a short queue so early packets don't cut corners or restart a glide.
    const points = track || [previous];
    points.push(next);
    if (points.length > 5) points.shift();
    this.tracks.set(next.id, points);
  }

  position(vehicle, now) {
    const points = this.tracks.get(vehicle.id);
    if (!points) return [vehicle.lon, vehicle.lat];
    const at = now - 1500;
    while (points.length > 1 && points[1].at <= at) points.shift();
    if (points.every(p => p.lon === vehicle.lon && p.lat === vehicle.lat)) {
      this.tracks.delete(vehicle.id);
      return [vehicle.lon, vehicle.lat];
    }
    const [a,b] = points;
    const fraction = Math.max(0, (at-a.at)/(b.at-a.at));
    return [
      a.lon + (b.lon-a.lon)*fraction,
      a.lat + (b.lat-a.lat)*fraction
    ];
  }
}

if (typeof module !== 'undefined') module.exports = FleetMotion;
