const {pinterest} = require('btch-downloader');
const link = process.argv[2];
if (!/^https:\/\/(?:www\.pinterest\.com\/pin\/\d+\/?|pin\.it\/[\w-]+\/?$)$/.test(link)) process.exit(2);
pinterest(link).then(data => {
  if (!data.status) process.exit(1);
  const pin = data.result;
  const best = map => Object.values(map || {}).sort((a,b) => (b.width||0)-(a.width||0))[0]?.url;
  console.log(JSON.stringify({video: best(pin.videos) || pin.video_url,
    image: best(pin.images) || pin.image || pin.image_url, isVideo: pin.is_video}));
}).catch(() => process.exit(1));
