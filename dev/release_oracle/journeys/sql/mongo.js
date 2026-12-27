// table
db.createCollection('{t}')

// drop
db.getCollection('{t}').drop()

// rename
db.getCollection('{a}').renameCollection('{b}')

// insert
let d=[];
for(let g={a};g<={b};g++){
  d.push({_id:g,customer_id:g%97,name:'Имя '/* allow-cyrillic */+g+' ünï 雪',amount:NumberDecimal(((g*7%100000)/100).toFixed(2)),updated_at:new Date(Date.UTC(2026,0,1)+g*1000+123),note:g%5==0?null:'n'+g});
  if(d.length==5000){db.getCollection('{t}').insertMany(d);d=[]}
}
if(d.length)db.getCollection('{t}').insertMany(d);
0

// change
db.getCollection('{t}').updateMany({_id:{$in:[1,2]}},{$set:{note:'upd{k}',amount:NumberDecimal('{k}.55')}});
db.getCollection('{t}').deleteOne({_id:{gone}})

// rows
db.getCollection('{t}').find().forEach(d=>print([d._id,d.customer_id,d.name,d.amount.toString(),d.updated_at.toISOString().replace('T',' ').replace('Z','000'),d.note===null?'<NULL>':d.note].join('|')))
