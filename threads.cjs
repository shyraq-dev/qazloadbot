const { threads } = require('btch-downloader');
const url = process.argv[2];
if (!/^https:\/\/www\.threads\.(com|net)\/(?:@[\w.]+\/post|t|post)\/[\w-]+$/.test(url)) process.exit(2);
function link(item) {
  if (typeof item === 'string') return item;
  if (Array.isArray(item)) return item.map(link).find(Boolean);
  return item?.url || item?.src;
}
threads(url).then(({status, result}) => {
  if (!status || !result || result.status === false) process.exit(1);
  const entries = [result, result.data, result.result, ...(Array.isArray(result) ? result : [])].filter(Boolean);
  const find = kind => entries.map(e => link(e[kind]) || link(e[kind+'_url']) ||
    link(e[kind+'s']) || (e.type === kind ? link(e) : undefined)).find(Boolean);
  const video = find('video'), image = find('image');
  const album = [];
  for (const e of [result,result.data,result.result].filter(Boolean)) {
    const list = [e, e.carousel_media, e.media, e.items, e.images, e.videos].find(a => Array.isArray(a) && a.length > 1);
    if (!list) continue;
    for (const entry of list) {
      if (!entry) continue;
      const movie = link(entry.video || entry.video_url) ||
        ((list === e.videos || entry.type === 'video' || /\.mp4(\?|$)/i.test(link(entry) || '')) ? link(entry) : undefined);
      const photo = link(entry.image || entry.image_url || entry.thumbnail) || (!movie ? link(entry) : undefined);
      if (photo || movie) album.push({image:photo,video:movie});
    }
    break;
  }
  console.log(JSON.stringify({album, type: video ? 'video' : result.type || 'image', image, video}));
}).catch(() => process.exit(1));
