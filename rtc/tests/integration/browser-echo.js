async grant => {
  const {Room,RoomEvent,Track,DataPacket_Kind}=await import('/client.mjs');
  const room=new Room(), audio=new AudioContext();
  const stats=window.stats={received:0, tone:0, data:0};
  room.on(RoomEvent.TrackSubscribed,(track,pub,participant)=>{
    if(participant.identity!=='python' || track.kind!=='audio')return;
    const element=track.attach();document.body.appendChild(element);
    const source=audio.createMediaStreamSource(new MediaStream([track.mediaStreamTrack]));
    const analyser=audio.createAnalyser();source.connect(analyser);
    const frequencies=new Float32Array(analyser.frequencyBinCount);
    const timer=setInterval(()=>{analyser.getFloatFrequencyData(frequencies);
      const val=Math.max(...frequencies);if(val< -60)return;
      stats.received++;const f=frequencies.indexOf(val)*audio.sampleRate/analyser.fftSize;
      if(Math.abs(f-640)<55)stats.tone++;},40);
    track.mediaStreamTrack.addEventListener('ended',()=>clearInterval(timer));
  });
  room.on(RoomEvent.DataReceived,(bytes,sender,kind,topic)=>{
    if(sender?.identity==='python' && topic==='proof' && new TextDecoder().decode(bytes)==='echo')stats.data++;
  });
  await audio.resume();await room.connect(grant.ws_url,grant.token,{fallbackUrls:grant.fallback_urls});
  const mic=audio.createMediaStreamDestination(), oscillator=audio.createOscillator(), gain=audio.createGain();
  oscillator.frequency.value=640;gain.gain.value=0.15;oscillator.connect(gain).connect(mic);oscillator.start();
  await room.localParticipant.publishTrack(mic.stream.getAudioTracks()[0],{source:Track.Source.Microphone,name:'signal',dtx:false});
  window.sendProbe=()=>room.localParticipant.publishData(new TextEncoder().encode('ping'),DataPacket_Kind.RELIABLE,{topic:'proof'});
  window.closeProbe=async()=>{await room.disconnect();await audio.close()};
}
