(() => {
 const profiles=window.RivomeshLegacyAnalytical??={};
 profiles.GREENPLUM={
  name:'Greenplum',brand:['greenplum.png'],endpointPrefix:'jdbc:postgresql://',
  endpointExample:'jdbc:postgresql://127.0.0.1:5432/warehouse',
  savedEndpoint:'jdbc:postgresql://greenplum.example:5432/warehouse',endpointHelp:'connectionMppEndpointHelp',
  mpp:true,journal:true,extraOrder:71
 };
})();
